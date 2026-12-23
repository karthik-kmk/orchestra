import hmac
from uuid import UUID

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient
from confluent_kafka.admin._acl import AclBinding, AclOperation, AclPermissionType
from confluent_kafka.admin._resource import ResourcePatternType, ResourceType
from confluent_kafka.admin._scram import (
    ScramCredentialInfo,
    ScramMechanism,
    UserScramCredentialAlteration,
    UserScramCredentialUpsertion,
)
from confluent_kafka.cimpl import NewTopic
from orchestra_contracts.registry import Route

from ..config import Internal


def account(key: str, credential: UUID, group: str) -> tuple[str, str]:
    principal = f"worker-{credential.hex}-{group}"
    return principal, hmac.digest(key.encode(), principal.encode(), "sha256").hex()


class CapacityError(Exception):
    pass


def provision(
    settings: Internal, credential: UUID, routes: list[Route], session: UUID
) -> None:
    admin = AdminClient(
        {
            "bootstrap.servers": settings.kafka,
            "security.protocol": "SASL_PLAINTEXT",
            "sasl.mechanism": "PLAIN",
            "sasl.username": "provision",
            "sasl.password": settings.kafka_provision_password.get_secret_value(),
            "socket.timeout.ms": 4000,
            "log_level": 0,
        }
    )
    existing = {
        t
        for t in admin.list_topics(timeout=4).topics
        if t.startswith("orchestra.task.dispatch.")
    }
    requested = {r.dispatch_topic for r in routes}
    if len(existing | requested) > settings.route_limit:
        raise CapacityError
    missing = requested - existing
    if missing:
        for result in admin.create_topics(
            [NewTopic(t, 1, -1) for t in sorted(missing)], request_timeout=4
        ).values():
            try:
                result.result(5)
            except KafkaException as exc:
                if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                    raise
    users: list[UserScramCredentialAlteration] = []
    grants = []
    for route in routes:
        name, password = account(
            settings.kafka_worker_key.get_secret_value(),
            credential,
            route.routing_group,
        )
        users.append(
            UserScramCredentialUpsertion(
                name,
                ScramCredentialInfo(ScramMechanism.SCRAM_SHA_256, 8192),
                password.encode(),
            )
        )
        grants.append(
            AclBinding(
                ResourceType.TOPIC,
                "orchestra.task.events.v1",
                ResourcePatternType.LITERAL,
                "User:" + name,
                "*",
                AclOperation.WRITE,
                AclPermissionType.ALLOW,
            )
        )
        for resource, value in [
            (ResourceType.TOPIC, "orchestra.task.control.v1"),
            (ResourceType.GROUP, f"orchestra-control-{session}"),
            (ResourceType.TOPIC, route.dispatch_topic),
            (ResourceType.GROUP, route.consumer_group),
        ]:
            grants.append(
                AclBinding(
                    resource,
                    value,
                    ResourcePatternType.LITERAL,
                    "User:" + name,
                    "*",
                    AclOperation.READ,
                    AclPermissionType.ALLOW,
                )
            )
    for future in admin.alter_user_scram_credentials(users, request_timeout=4).values():
        future.result(5)
    for grant in admin.create_acls(grants, request_timeout=4).values():
        grant.result(5)
    metadata = admin.list_topics(timeout=4)
    if any(
        t not in metadata.topics
        or not metadata.topics[t].partitions
        or any(p.leader < 0 for p in metadata.topics[t].partitions.values())
        for t in requested
    ):
        raise TimeoutError("Route unavailable")
