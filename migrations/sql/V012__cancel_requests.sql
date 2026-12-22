-- Only expose routing identifiers. No command payloads or outbox mutations.
CREATE INDEX api_cancel_requests ON messaging.api_outbox (organization_id, partition_key)
    WHERE event_type = 'workflow.cancel' AND topic = 'orchestra.workflow.commands.v1';
CREATE VIEW messaging.cancel_requests AS
    SELECT organization_id, partition_key AS execution_key
    FROM messaging.api_outbox
    WHERE event_type = 'workflow.cancel' AND topic = 'orchestra.workflow.commands.v1';
GRANT SELECT ON messaging.cancel_requests TO orchestra_orchestrator;
