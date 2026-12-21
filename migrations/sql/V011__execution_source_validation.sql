GRANT SELECT (organization_id, id, workflow_version_id, requested_by, trigger_type, inputs, accepted_at)
    ON workflow.execution_requests TO orchestra_orchestrator;
