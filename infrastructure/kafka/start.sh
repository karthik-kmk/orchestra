#!/bin/sh
set -eu
umask 077
cat >/tmp/server.jaas <<EOF
KafkaServer {
 org.apache.kafka.common.security.plain.PlainLoginModule required
 username="node" password="$NODE_PASSWORD"
 user_scheduler="$SCHEDULER_BROKER_PASSWORD" user_api="$API_BROKER_PASSWORD" user_orchestrator="$ENGINE_BROKER_PASSWORD"
 user_node="$NODE_PASSWORD" user_probe="$PROBE_PASSWORD" user_provision="$PROVISION_PASSWORD";
 org.apache.kafka.common.security.scram.ScramLoginModule required;
};
EOF
cat >/tmp/node.properties <<EOF
security.protocol=SASL_PLAINTEXT
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="node" password="$NODE_PASSWORD";
EOF
unset SCHEDULER_BROKER_PASSWORD API_BROKER_PASSWORD ENGINE_BROKER_PASSWORD NODE_PASSWORD PROBE_PASSWORD PROVISION_PASSWORD
export KAFKA_OPTS="-Djava.security.auth.login.config=/tmp/server.jaas"
exec /etc/kafka/docker/run
