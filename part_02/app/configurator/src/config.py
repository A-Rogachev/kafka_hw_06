import json
import os
from typing import Final, Literal, NotRequired, TypedDict

NIFI_URL = os.getenv("NIFI_URL", "http://localhost:8080")
REDIS_HOST: Final[str] = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT: Final[int] = os.getenv("REDIS_PORT", 63677)
HTTP_NIFI_PORT: Final[int] = 8443

PG_ID: str = "root"
HEADERS: dict[str, str] = {"Content-Type": "application/json"}

KAFKA_BOOTSTRAP_SERVERS: Final[str] = "kafka-1:9092"
KAFKA_TOPIC: Literal["user-clicks"] = "user-clicks"
RABBITMQ_HOST: Final[str] = "rabbitmq"
RABBITMQ_PORT: Final[str] = "5672"
RABBIT_MQ_QUEUE: Literal["clicks"] = "clicks"
USER_NAME: Final[str] = "guest"
PASSWORD: Final[str] = "guest"
HTTP_URL: Literal["clicks"] = "clicks"


JOLT_SPEC_COMMON: Final[dict] = {
    "operation": "shift",
    "spec": {"user_id": "user_id", "page": "page", "timestamp": "timestamp"},
}
JOLT_SPEC_WEB: Final[list[dict]] = [JOLT_SPEC_COMMON, {"operation": "default", "spec": {"source": "web"}}]
JOLT_SPEC_QUEUE: Final[list[dict]] = [JOLT_SPEC_COMMON, {"operation": "default", "spec": {"source": "queue"}}]


class ProcessorConfig(TypedDict):
    name: str
    type: str
    position: dict[str, int]
    properties: dict[str, str | None]
    auto_terminated: NotRequired[list[str]]


CONFIGS: dict[str, ProcessorConfig] = {
    "http_listener": ProcessorConfig(
        name="HTTP Listener",
        type="org.apache.nifi.processors.standard.ListenHTTP",
        position={"x": 300, "y": 300},
        properties={
            "Listening Port": str(HTTP_NIFI_PORT),
            "Base Path": HTTP_URL,
            "Return Code": "200",
            "HTTP Headers to receive as Attributes (Regex)": ".*",
        },
    ),
    "queue_listener": ProcessorConfig(
        name="RabbitMQ Consumer",
        type="org.apache.nifi.amqp.processors.ConsumeAMQP",
        position={"x": 300, "y": 600},
        properties={
            "Host Name": RABBITMQ_HOST,
            "Port": RABBITMQ_PORT,
            "Virtual Host": "/",
            "User Name": USER_NAME,
            "Password": PASSWORD,
            "Queue": RABBIT_MQ_QUEUE,
        },
    ),
    "kafka_publisher": ProcessorConfig(
        name="Kafka Publisher",
        type="org.apache.nifi.processors.kafka.pubsub.PublishKafka_2_0",
        position={"x": 1000, "y": 300},
        properties={
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "security.protocol": "PLAINTEXT",
            "sasl.mechanism": "GSSAPI",
            "sasl.kerberos.service.name": None,
            "kerberos-credentials-service": None,
            "sasl.kerberos.principal": None,
            "sasl.kerberos.keytab": None,
            "sasl.username": None,
            "sasl.password": None,
            "sasl.token.auth": "false",
            "aws.profile.name": None,
            "ssl.context.service": None,
            "topic": KAFKA_TOPIC,
            "acks": "1",
            "Failure Strategy": "Route to Failure",
            "use-transactions": "false",
            "transactional-id-prefix": None,
            "attribute-name-regex": None,
            "message-header-encoding": "UTF-8",
            "kafka-key": None,
            "key-attribute-encoding": "utf-8",
            "message-demarcator": None,
            "max.request.size": "1 MB",
            "ack.wait.time": "5 secs",
            "max.block.ms": "5 sec",
            "partitioner.class": "org.apache.kafka.clients.producer.internals.DefaultPartitioner",
            "partition": None,
            "compression.type": "none",
        },
        auto_terminated=["success", "failure"],
    ),
    "jolt_web": ProcessorConfig(
        name="Jolt Transform Web",
        type="org.apache.nifi.processors.standard.JoltTransformJSON",
        position={"x": 650, "y": 300},
        properties={
            "jolt-spec": json.dumps(JOLT_SPEC_WEB, ensure_ascii=False),
            "jolt-transform": "jolt-transform-chain",
        },
        auto_terminated=["failure"],
    ),
    "jolt_queue": ProcessorConfig(
        name="Jolt Transform Queue",
        type="org.apache.nifi.processors.standard.JoltTransformJSON",
        position={"x": 650, "y": 600},
        properties={
            "jolt-spec": json.dumps(JOLT_SPEC_QUEUE, ensure_ascii=False),
            "jolt-transform": "jolt-transform-chain",
        },
        auto_terminated=["failure"],
    ),
}
