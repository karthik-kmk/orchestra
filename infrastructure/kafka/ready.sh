#!/bin/sh
set -eu
admin() {
    /opt/kafka/bin/kafka-acls.sh --bootstrap-server kafka:9092 --command-config /tmp/node.properties --add --allow-principal User:provision "$@"
}
if [ ! -f /tmp/acl-ready ]; then
    admin --cluster --operation Alter --operation Describe
    admin --topic orchestra.task.dispatch. --resource-pattern-type prefixed --operation Create --operation Describe
    touch /tmp/acl-ready
fi
exec /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --command-config /tmp/node.properties --list
