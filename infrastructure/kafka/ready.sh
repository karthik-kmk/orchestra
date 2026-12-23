#!/bin/sh
set -eu
admin() {
    /opt/kafka/bin/kafka-acls.sh --bootstrap-server "${BOOTSTRAP:-kafka:9092}" --command-config /tmp/node.properties --add --allow-principal User:provision "$@"
}
if [ ! -f /tmp/acl-ready ]; then
    admin --cluster --operation Alter --operation Describe
    admin --topic orchestra.task.dispatch. --resource-pattern-type prefixed --operation Create --operation Describe
    for topic in workflow.commands task.events workflow.events task.control dead-letter; do
        /opt/kafka/bin/kafka-topics.sh --bootstrap-server "${BOOTSTRAP:-kafka:9092}" --command-config /tmp/node.properties --create --if-not-exists --topic "orchestra.$topic.v1" --partitions 3 --replication-factor "${KAFKA_DEFAULT_REPLICATION_FACTOR:-1}"
    done
    grant() {
        principal=$1
        operation=$2
        shift 2
        /opt/kafka/bin/kafka-acls.sh --bootstrap-server "${BOOTSTRAP:-kafka:9092}" --command-config /tmp/node.properties --add --allow-principal "User:$principal" --operation "$operation" "$@"
    }
    grant scheduler Write --topic orchestra.workflow.commands.v1
    grant api Write --topic orchestra.workflow.commands.v1
    grant orchestrator Read --topic orchestra.workflow.commands.v1 --topic orchestra.task.events.v1 --group orchestra-orchestrator-commands-v1 --group orchestra-orchestrator-results-v1
    grant orchestrator Write --topic orchestra.workflow.events.v1 --topic orchestra.task.control.v1 --topic orchestra.dead-letter.v1
    grant orchestrator Write --topic orchestra.task.dispatch. --resource-pattern-type prefixed
    touch /tmp/acl-ready
fi
exec /opt/kafka/bin/kafka-topics.sh --bootstrap-server "${BOOTSTRAP:-kafka:9092}" --command-config /tmp/node.properties --list
