GRANT USAGE ON SCHEMA scheduling TO orchestra_orchestrator;
CREATE VIEW scheduling.accepted_sources AS
 SELECT organization_id, execution_id AS id, id AS source_id, workflow_version_id, inputs, accepted_at
 FROM scheduling.schedule_occurrences WHERE status='ACCEPTED';
GRANT SELECT ON scheduling.accepted_sources TO orchestra_orchestrator;
CREATE INDEX scheduled_recovery ON scheduling.schedule_occurrences(accepted_at,execution_id) WHERE status='ACCEPTED';
