CREATE INDEX ON identity.users (organization_id, role) WHERE is_active;
CREATE INDEX ON identity.sessions (organization_id, user_id, expires_at) WHERE revoked_at IS NULL;
CREATE INDEX ON identity.refresh_tokens (organization_id, session_id, issued_at DESC);
CREATE INDEX ON workflow.execution_requests (organization_id, accepted_at DESC, id);
CREATE INDEX ON registry.worker_sessions (heartbeat_expires_at) WHERE ended_at IS NULL;
CREATE INDEX ON registry.worker_capabilities (organization_id, task_version_id, worker_session_id);
CREATE INDEX ON execution.workflow_executions (organization_id, created_at DESC, id);
CREATE INDEX ON execution.workflow_executions (organization_id, status, created_at) WHERE status IN ('PENDING','RUNNING','CANCELLING');
CREATE INDEX ON execution.workflow_executions (organization_id, workflow_version_id, created_at DESC);
CREATE INDEX ON execution.task_executions (priority DESC, created_at, id) WHERE status = 'READY';
CREATE INDEX ON execution.task_executions (next_retry_at, id) WHERE status = 'RETRY_WAIT';
CREATE INDEX ON execution.task_executions (workflow_execution_id, status);
CREATE INDEX ON execution.task_dependencies (organization_id, workflow_execution_id, downstream_task_id);
CREATE INDEX ON execution.task_attempts (claim_by, id) WHERE status = 'DISPATCHED';
CREATE INDEX ON execution.task_attempts (worker_session_id, claimed_at DESC);
CREATE INDEX ON execution.task_leases (expires_at, task_execution_id);
CREATE INDEX ON execution.execution_state_events (organization_id, workflow_execution_id, id);
CREATE INDEX ON execution.artifacts (organization_id, task_attempt_id);
CREATE INDEX ON execution.task_logs (organization_id, task_attempt_id, sequence_number);
CREATE INDEX ON scheduling.schedules (next_run_at, id) WHERE enabled AND archived_at IS NULL;
CREATE INDEX ON scheduling.schedule_occurrences (schedule_id, scheduled_at) WHERE status = 'QUEUED';
CREATE INDEX ON scheduling.schedule_occurrences (schedule_id, execution_id) WHERE status = 'ACCEPTED';
CREATE INDEX ON messaging.api_outbox (available_at, created_at, id) WHERE status = 'PENDING';
CREATE INDEX ON messaging.orchestrator_outbox (available_at, created_at, id) WHERE status = 'PENDING';
CREATE INDEX ON messaging.scheduler_outbox (available_at, created_at, id) WHERE status = 'PENDING';
CREATE INDEX ON messaging.api_outbox (claim_expires_at, id) WHERE status = 'CLAIMED';
CREATE INDEX ON messaging.orchestrator_outbox (claim_expires_at, id) WHERE status = 'CLAIMED';
CREATE INDEX ON messaging.scheduler_outbox (claim_expires_at, id) WHERE status = 'CLAIMED';
CREATE INDEX ON messaging.api_outbox (published_at) WHERE status = 'PUBLISHED';
CREATE INDEX ON messaging.orchestrator_outbox (published_at) WHERE status = 'PUBLISHED';
CREATE INDEX ON messaging.scheduler_outbox (published_at) WHERE status = 'PUBLISHED';
CREATE INDEX ON messaging.api_processed_events (processed_at);
CREATE INDEX ON messaging.orchestrator_processed_events (processed_at);
CREATE INDEX ON messaging.scheduler_processed_events (processed_at);
CREATE INDEX ON audit.audit_logs (organization_id, created_at DESC, id);
CREATE INDEX ON audit.audit_logs (organization_id, resource_type, resource_id, created_at DESC);
CREATE INDEX ON identity.refresh_tokens (organization_id, session_id, parent_token_id);
CREATE INDEX ON workflow.workflows (organization_id, created_by);
CREATE INDEX ON workflow.workflow_drafts (organization_id, updated_by);
CREATE INDEX ON workflow.workflow_versions (organization_id, published_by);
CREATE INDEX ON workflow.execution_requests (organization_id, workflow_version_id);
CREATE INDEX ON registry.task_versions (organization_id, task_definition_id);
CREATE INDEX ON registry.workers (organization_id, credential_id);
CREATE INDEX ON registry.worker_sessions (organization_id, worker_id);
CREATE INDEX ON execution.workflow_executions (organization_id, triggered_by);
CREATE INDEX ON execution.task_executions (organization_id, task_version_id);
CREATE INDEX ON execution.task_attempts (organization_id, worker_session_id);
CREATE INDEX ON execution.task_leases (organization_id, worker_session_id);
CREATE INDEX ON execution.execution_state_events (organization_id, workflow_execution_id, task_execution_id);
CREATE INDEX ON execution.execution_state_events (organization_id, task_execution_id, task_attempt_id);
CREATE INDEX ON scheduling.schedules (organization_id, workflow_version_id);
CREATE INDEX ON scheduling.schedules (organization_id, created_by);
CREATE INDEX ON scheduling.schedule_occurrences (organization_id, schedule_id);
CREATE INDEX ON scheduling.schedule_occurrences (organization_id, workflow_version_id);
CREATE INDEX ON execution.artifacts (organization_id, workflow_execution_id);
CREATE INDEX ON execution.artifacts (organization_id, workflow_execution_id, task_execution_id);
CREATE INDEX ON execution.artifacts (organization_id, task_execution_id, task_attempt_id);
CREATE INDEX ON audit.audit_logs (organization_id, actor_user_id);
CREATE INDEX ON audit.audit_logs (organization_id, actor_credential_id);

GRANT USAGE ON SCHEMA identity, workflow, registry, execution, scheduling, messaging, audit TO orchestra_api;
GRANT USAGE ON SCHEMA workflow, registry, execution, messaging, audit TO orchestra_orchestrator;
GRANT USAGE ON SCHEMA workflow, scheduling, execution, messaging, audit TO orchestra_scheduler;
GRANT SELECT, INSERT, UPDATE ON identity.organizations, identity.users, identity.sessions,
    identity.refresh_tokens, identity.service_credentials, workflow.workflows, workflow.workflow_drafts,
    registry.workers, registry.worker_sessions TO orchestra_api;
GRANT SELECT, INSERT ON workflow.workflow_versions, workflow.execution_requests,
    registry.task_definitions, registry.task_versions, registry.worker_capabilities, audit.audit_logs TO orchestra_api;
GRANT SELECT ON workflow.workflows, workflow.workflow_versions TO orchestra_scheduler, orchestra_orchestrator;
GRANT SELECT ON registry.task_definitions, registry.task_versions, registry.workers,
    registry.worker_sessions, registry.worker_capabilities TO orchestra_orchestrator;
GRANT SELECT, INSERT, UPDATE ON execution.workflow_executions, execution.task_executions,
    execution.task_dependencies, execution.task_attempts TO orchestra_orchestrator;
GRANT SELECT, INSERT, UPDATE, DELETE ON execution.task_leases TO orchestra_orchestrator;
GRANT SELECT, INSERT ON execution.execution_state_events, execution.artifacts, execution.task_logs TO orchestra_orchestrator;
GRANT USAGE ON SEQUENCE execution.execution_state_events_id_seq, execution.task_logs_id_seq TO orchestra_orchestrator;
GRANT SELECT (organization_id, id, status) ON execution.workflow_executions TO orchestra_scheduler;
GRANT SELECT, INSERT, UPDATE ON scheduling.schedules, scheduling.schedule_occurrences TO orchestra_scheduler;
GRANT SELECT ON execution.workflow_executions, execution.task_executions, execution.task_dependencies,
    execution.task_attempts, execution.execution_state_events, execution.artifacts, execution.task_logs,
    scheduling.schedules, scheduling.schedule_occurrences TO orchestra_api;
GRANT INSERT ON audit.audit_logs TO orchestra_scheduler, orchestra_orchestrator;
GRANT USAGE ON SEQUENCE audit.audit_logs_id_seq TO orchestra_api, orchestra_scheduler, orchestra_orchestrator;
GRANT SELECT, INSERT, UPDATE ON messaging.api_outbox TO orchestra_api;
GRANT SELECT, INSERT ON messaging.api_processed_events TO orchestra_api;
GRANT SELECT, INSERT, UPDATE ON messaging.orchestrator_outbox TO orchestra_orchestrator;
GRANT SELECT, INSERT ON messaging.orchestrator_processed_events TO orchestra_orchestrator;
GRANT SELECT, INSERT, UPDATE ON messaging.scheduler_outbox TO orchestra_scheduler;
GRANT SELECT, INSERT ON messaging.scheduler_processed_events TO orchestra_scheduler;

CREATE VIEW execution.run_diagnostics AS
    SELECT organization_id, id, status, created_at, completed_at FROM execution.workflow_executions;
CREATE VIEW registry.worker_diagnostics AS
    SELECT organization_id, worker_id, status, heartbeat_expires_at FROM registry.worker_sessions;
GRANT USAGE ON SCHEMA execution, registry TO orchestra_readonly;
GRANT SELECT ON execution.run_diagnostics, registry.worker_diagnostics TO orchestra_readonly;
