import os
from uuid import uuid4
import asyncpg


async def reject(db, error, statement, *args):
    try:
        await db.execute(statement, *args)
    except error:
        return
    raise AssertionError(statement)


async def connect(role):
    name = "orchestra_" + role
    db = await asyncpg.connect(
        host="postgres",
        user=name,
        database="orchestra_test",
        password=os.environ[
            "DB_PASSWORD" if role == "api" else role.upper() + "_PASSWORD"
        ],
        timeout=5,
        command_timeout=5,
    )
    assert await db.fetchval("SELECT current_user") == name
    assert not await db.fetchval(
        "SELECT rolsuper OR rolcreatedb OR rolcreaterole OR rolbypassrls FROM pg_roles WHERE rolname=current_user"
    )
    return db


async def check_database(org, user, credential):
    dbs = [
        await connect(role) for role in ["api", "orchestrator", "scheduler", "readonly"]
    ]
    api, orch, scheduler, reader = dbs
    denied = asyncpg.InsufficientPrivilegeError
    duplicate = asyncpg.UniqueViolationError
    foreign = asyncpg.ForeignKeyViolationError
    for db in dbs:
        for stmt in [
            "CREATE SCHEMA unauthorized",
            "CREATE TABLE public.unauthorized(id int)",
            "SET ROLE orchestra_migrator",
            "DELETE FROM audit.audit_logs",
            "UPDATE audit.audit_logs SET action='invalid'",
            "ALTER TABLE identity.users ADD unauthorized int",
        ]:
            await reject(db, denied, stmt)
        assert not await db.fetchval(
            "SELECT EXISTS(SELECT FROM pg_tables WHERE tableowner=current_user)"
        )
        if db != api:
            for field in [
                "password_hash FROM identity.users",
                "token_hash FROM identity.refresh_tokens",
                "secret_hash FROM identity.service_credentials",
                "id FROM identity.sessions",
            ]:
                await reject(db, denied, "SELECT " + field)
    for stmt in [
        "UPDATE execution.workflow_executions SET status='FAILED'",
        "DELETE FROM scheduling.schedules",
        "UPDATE workflow.workflow_versions SET version=1",
        "UPDATE registry.task_versions SET version='2'",
    ]:
        await reject(api, denied, stmt)
    await orch.fetch(
        "SELECT organization_id,execution_key FROM messaging.cancel_requests LIMIT 1"
    )
    await reject(orch, denied, "SELECT envelope FROM messaging.api_outbox")
    await reject(
        orch,
        denied,
        "UPDATE messaging.cancel_requests SET execution_key='invalid' WHERE FALSE",
    )
    await reject(orch, denied, "UPDATE workflow.workflows SET name='invalid'")
    await reject(scheduler, denied, "SELECT inputs FROM execution.workflow_executions")
    await reject(
        api, denied, "UPDATE scheduling.schedules SET enabled=false WHERE false"
    )
    await reject(orch, denied, "SELECT * FROM scheduling.schedule_occurrences")
    await orch.fetch("SELECT * FROM scheduling.accepted_sources LIMIT 0")
    await scheduler.fetch(
        "SELECT organization_id,id,status FROM execution.workflow_executions"
    )
    await reader.fetch("SELECT * FROM execution.run_diagnostics")
    await reader.fetch("SELECT * FROM registry.worker_diagnostics")
    await reject(reader, denied, "SELECT * FROM execution.workflow_executions")
    assert await api.fetchval(
        "SELECT bool_and(password_hash LIKE '$argon2id%') FROM identity.users"
    )
    other = await api.fetchval(
        "INSERT INTO identity.organizations(slug,name) VALUES('other','other') RETURNING id"
    )
    workflow = "INSERT INTO workflow.workflows(organization_id,id,name,created_by) VALUES($1,$2,'sample',$3)"
    await reject(api, foreign, workflow, other, uuid4(), user)
    (
        wf,
        version,
        definition,
        task_version,
        worker,
        session,
        run,
        task,
        attempt,
        schedule,
    ) = [uuid4() for _ in range(10)]
    await api.execute(workflow, org, wf, user)
    publish = "INSERT INTO workflow.workflow_versions(organization_id,id,workflow_id,version,definition,definition_hash,published_by) VALUES($1,$2,$3,1,'{}',$4,$5)"
    await api.execute(publish, org, version, wf, bytes(32), user)
    await reject(api, duplicate, publish, org, uuid4(), wf, bytes(32), user)
    await api.execute(
        "INSERT INTO registry.task_definitions(organization_id,id,name,category) VALUES($1,$2,'demo.run','CUSTOM')",
        org,
        definition,
    )
    await api.execute(
        "INSERT INTO registry.task_versions(organization_id,id,task_definition_id,version,input_schema,output_schema,contract_fingerprint,execution_mode) VALUES($1,$2,$3,'1.0.0','{}','{}',$4,'ASYNC')",
        org,
        task_version,
        definition,
        bytes(32),
    )
    await api.execute(
        "INSERT INTO registry.workers(organization_id,id,credential_id,name) VALUES($1,$2,$3,'example')",
        org,
        worker,
        credential,
    )
    await api.execute(
        "INSERT INTO registry.worker_sessions(organization_id,id,worker_id,status,concurrency_limit,heartbeat_expires_at) VALUES($1,$2,$3,'ONLINE',1,now()+interval '1 minute')",
        org,
        session,
        worker,
    )
    await orch.execute(
        "INSERT INTO execution.workflow_executions(organization_id,id,workflow_version_id,trigger_type) VALUES($1,$2,$3,'API')",
        org,
        run,
        version,
    )
    await orch.execute(
        "INSERT INTO execution.task_executions(organization_id,id,workflow_execution_id,node_id,task_version_id,unresolved_dependencies,max_attempts,timeout_seconds,retry_policy) VALUES($1,$2,$3,'sample',$4,0,1,30,'{}')",
        org,
        task,
        run,
        task_version,
    )
    dispatch = "INSERT INTO execution.task_attempts(organization_id,id,task_execution_id,dispatch_generation,claim_by) VALUES($1,$2,$3,$4,now()+interval '10 seconds')"
    await orch.execute(dispatch, org, attempt, task, 1)
    await reject(orch, duplicate, dispatch, org, uuid4(), task, 2)
    lease = "INSERT INTO execution.task_leases(organization_id,task_execution_id,task_attempt_id,worker_session_id,fencing_token,expires_at) VALUES($1,$2,$3,$4,$5,now()+interval '10 seconds')"
    await reject(orch, foreign, lease, org, task, attempt, session, 1)
    await orch.execute(
        "UPDATE execution.task_attempts SET status='RUNNING',worker_session_id=$1,attempt_number=1,fencing_token=1,claimed_at=now(),deadline_at=now()+interval '30 seconds' WHERE id=$2",
        session,
        attempt,
    )
    await reject(orch, foreign, lease, org, task, attempt, session, 2)
    await orch.execute(lease, org, task, attempt, session, 1)
    await reject(orch, duplicate, lease, org, task, attempt, session, 1)
    await scheduler.execute(
        "INSERT INTO scheduling.schedules(organization_id,id,workflow_version_id,created_by,name,schedule_type,run_at,overlap_policy,misfire_policy,enabled) VALUES($1,$2,$3,$4,'daily','ONCE',now(),'ALLOW','SKIP',false)",
        org,
        schedule,
        version,
        user,
    )
    occurrence = "INSERT INTO scheduling.schedule_occurrences(organization_id,id,schedule_id,scheduled_at,workflow_version_id,inputs,schedule_revision,execution_id,status) VALUES($1,gen_random_uuid(),$2,'2030-01-01',$3,'{}',1,gen_random_uuid(),'QUEUED')"
    await scheduler.execute(occurrence, org, schedule, version)
    await reject(scheduler, duplicate, occurrence, org, schedule, version)
    inbox = "INSERT INTO messaging.api_processed_events(organization_id,consumer_name,event_id,event_type,source_topic,source_partition,source_offset) VALUES($1,$2,$3,'test','test',1,1)"
    tx = api.transaction()
    await tx.start()
    await api.execute(inbox, org, "one", run)
    await tx.rollback()
    await api.execute(inbox, org, "one", run)
    await reject(api, duplicate, inbox, org, "one", run)
    await api.execute(inbox, org, "two", run)
    await api.execute(inbox, other, "one", run)
    await reject(orch, denied, inbox, org, "three", run)
    for db in dbs:
        await db.close()
    print("Database constraints, role isolation and rollback passed")
