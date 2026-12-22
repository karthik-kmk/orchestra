import asyncio
from datetime import timedelta
from uuid import UUID, uuid4, uuid5

from fastapi import HTTPException
from orchestra_contracts.registry import (
    HeartbeatResponse,
    RegistrationRequest,
    RegistrationResponse,
    Route,
)

from ..config import Internal
from ..models.catalog import Capability, Definition, Session, Version, Worker
from ..models.identity import Credential
from ..repositories.catalog import Catalog
from ..services.user_service import Administration, verify


async def authenticate(ctx: Administration, raw: str, scope: str) -> Credential:
    credential = await verify(ctx, raw)
    if not credential:
        await ctx.denied("worker.auth", 401, "INVALID_TOKEN")
    if credential.principal_type != "WORKER" or scope not in credential.scopes:
        await ctx.denied("worker.scope", 403, "FORBIDDEN")
    return credential


async def plan(
    ctx: Administration, credential: Credential, data: RegistrationRequest, save: bool
) -> tuple[RegistrationResponse, bool]:
    org = credential.organization_id
    repo = Catalog(ctx.db, org)
    pairs = {(t.name, t.version) for t in data.tasks}
    versions = {(v.name, v.version): v for v in await repo.versions(pairs=pairs)}
    definitions = await repo.known({name for name, _ in pairs})
    worker = await repo.worker(data.worker_name)
    if worker and worker.credential_id != credential.id:
        await ctx.denied("worker.owner", 403, "FORBIDDEN")
    wid = worker.id if worker else uuid5(org, "worker:" + data.worker_name)
    sid = data.registration_id
    current = await repo.session(sid)
    routes = []
    for t in data.tasks:
        namespace = t.name.rsplit(".", 1)[0]
        if namespace not in credential.allowed_namespaces:
            await ctx.denied("worker.namespace", 403, "NAMESPACE_FORBIDDEN")
        known = versions.get((t.name, t.version))
        if known and known.contract_fingerprint != t.fingerprint():
            await ctx.denied("registry.conflict", 409, "CONTRACT_CONFLICT")
        vid = known.id if known else uuid5(org, "task:" + t.name + "@" + t.version)
        group = org.hex + "-" + vid.hex
        routes.append(
            Route(
                task_version_id=vid,
                task_name=t.name,
                task_version=t.version,
                routing_group=group,
                dispatch_topic=f"orchestra.task.dispatch.{group}.v1",
                consumer_group=f"orchestra-workers-{group}-v1",
            )
        )
    response = RegistrationResponse(worker_id=wid, session_id=sid, capabilities=routes)
    if current:
        capabilities = await repo.capabilities(sid)
        if (
            current.worker_id != wid
            or current.ended_at
            or current.heartbeat_expires_at <= await repo.clock()
            or current.concurrency_limit != data.concurrency
            or {c.task_version_id for c in capabilities}
            != {r.task_version_id for r in routes}
        ):
            await ctx.denied("worker.conflict", 409, "INVALID_STATE")
        return response, False
    if not save:
        return response, True
    if not worker:
        ctx.db.add(
            Worker(
                organization_id=org,
                id=wid,
                name=data.worker_name,
                credential_id=credential.id,
            )
        )
    for t in data.tasks:
        if t.name not in definitions:
            definition = Definition(
                organization_id=org,
                id=uuid4(),
                name=t.name,
                category="BUILTIN" if t.name.startswith("builtin.") else "CUSTOM",
            )
            ctx.db.add(definition)
            definitions[t.name] = definition
    await ctx.db.flush()
    for t, r in zip(data.tasks, routes, strict=True):
        if (t.name, t.version) not in versions:
            ctx.db.add(
                Version(
                    organization_id=org,
                    id=r.task_version_id,
                    task_definition_id=definitions[t.name].id,
                    contract_fingerprint=bytes.fromhex(t.fingerprint()),
                    **t.model_dump(exclude={"name", "contract_fingerprint"}),
                )
            )
    previous = await repo.session(wid, True)
    stamp = await repo.clock()
    if previous:
        previous.ended_at = stamp
        previous.status = "OFFLINE"
    await ctx.db.flush()
    ctx.db.add(
        Session(
            organization_id=org,
            id=sid,
            worker_id=wid,
            status="ONLINE",
            concurrency_limit=data.concurrency,
            last_heartbeat_at=stamp,
            heartbeat_expires_at=stamp + timedelta(seconds=15),
        )
    )
    await ctx.db.flush()
    for route in routes:
        ctx.db.add(
            Capability(
                organization_id=org,
                worker_session_id=sid,
                task_version_id=route.task_version_id,
                routing_group=route.routing_group,
            )
        )
    ctx.audit(org, "worker.register", "worker", wid, credential=credential.id)
    return response, True


async def register(
    ctx: Administration, raw: str, data: RegistrationRequest
) -> tuple[RegistrationResponse, bool]:
    from confluent_kafka import KafkaException

    from ..infrastructure.routing import CapacityError, provision

    settings: Internal = ctx.req.app.state.settings
    gate: asyncio.Lock = ctx.req.app.state.provision_lock
    async with gate:
        credential = await authenticate(ctx, raw, "worker:register")
        cid = credential.id
        result, new = await plan(ctx, credential, data, False)
        if not new:
            return result, new
        # Release every database lock before touching Kafka. IDs are stable across retries.
        await ctx.db.rollback()
        try:
            await asyncio.to_thread(
                provision, settings, cid, result.capabilities, result.session_id
            )
        except CapacityError:
            raise HTTPException(503, "CAPACITY_UNAVAILABLE") from None
        except (KafkaException, TimeoutError):
            raise HTTPException(
                503, "DEPENDENCY_UNAVAILABLE", headers={"Retry-After": "3"}
            ) from None
        await ctx.repo.organization(lock=True)
        credential = await authenticate(ctx, raw, "worker:register")
        return await plan(ctx, credential, data, True)


async def heartbeat(
    ctx: Administration, raw: str, id: UUID, active: int | None
) -> HeartbeatResponse | None:
    credential = await authenticate(
        ctx, raw, "worker:heartbeat" if active is not None else "worker:disconnect"
    )
    repo = Catalog(ctx.db, credential.organization_id)
    session = await repo.session(id)
    if not session:
        raise HTTPException(404, "RESOURCE_NOT_FOUND")
    worker = await ctx.db.get(Worker, session.worker_id)
    if not worker or worker.credential_id != credential.id:
        await ctx.denied("worker.owner", 403, "FORBIDDEN")
    stamp = await repo.clock()
    if active is None:
        if not session.ended_at:
            session.ended_at = stamp
            session.status = "OFFLINE"
        return None
    if session.ended_at or session.heartbeat_expires_at <= stamp:
        raise HTTPException(409, "INVALID_STATE")
    session.last_heartbeat_at = stamp
    session.heartbeat_expires_at = stamp + timedelta(seconds=15)
    session.reported_active_tasks = active
    return HeartbeatResponse(
        session_id=id,
        desired_status="DRAINING" if session.status == "DRAINING" else "ONLINE",
        server_time=stamp,
        heartbeat_expires_at=session.heartbeat_expires_at,
    )


async def broker_accounts(
    ctx: Administration, raw: str, id: UUID
) -> dict[str, dict[str, str]]:
    from ..infrastructure.routing import account

    credential = await authenticate(ctx, raw, "worker:claim")
    repo = Catalog(ctx.db, credential.organization_id)
    session = await repo.session(id)
    if (
        not session
        or session.status != "ONLINE"
        or session.ended_at
        or session.heartbeat_expires_at <= await repo.clock()
    ):
        raise HTTPException(409, "INVALID_STATE")
    worker = await ctx.db.get(Worker, session.worker_id)
    if not worker or worker.credential_id != credential.id:
        raise HTTPException(403, "FORBIDDEN")
    settings: Internal = ctx.req.app.state.settings
    result = {}
    for cap in await repo.capabilities(id):
        username, password = account(
            settings.kafka_worker_key.get_secret_value(),
            credential.id,
            cap.routing_group,
        )
        result[cap.routing_group] = dict(username=username, password=password)
    return result
