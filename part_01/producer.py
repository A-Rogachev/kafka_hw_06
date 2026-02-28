import logging
import sys
from datetime import datetime
from pathlib import Path

from confluent_kafka import KafkaException, Message, SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.json_schema import JSONSerializer
from confluent_kafka.serialization import StringSerializer

from config import CONFIG, schema_registry_config
from schema import json_schema_str

sys.path.insert(0, str(Path(__file__).resolve().parent))

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)


schema_registry_client = SchemaRegistryClient(schema_registry_config)


json_serializer = JSONSerializer(json_schema_str, schema_registry_client, to_dict=lambda obj, ctx: obj)
string_serializer = StringSerializer("utf_8")


producer = SerializingProducer(
    {
        "bootstrap.servers": CONFIG.BOOTSTRAP_SERVERS,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "SCRAM-SHA-512",
        "sasl.username": CONFIG.PRODUCER_USERNAME,
        "sasl.password": CONFIG.PRODUCER_PASSWORD,
        "ssl.ca.location": CONFIG.SSL_CA_LOCATION,
        "key.serializer": string_serializer,
        "value.serializer": json_serializer,
    }
)


def delivery_report(err: KafkaException | None, msg: Message) -> None:
    if err:
        logger.error(f"Failed: {err}")
        return
    logger.info(f"Message sent: partition={msg.partition()}, offset={msg.offset()}")


mock_events = [
    {
        "user_id": "user_001",
        "event_type": "LOGIN",
        "timestamp": int(datetime.now().timestamp() * 1000),
        "metadata": {"ip": "192.168.1.1"},
    },
    {
        "user_id": "user_002",
        "event_type": "VIEW",
        "timestamp": int(datetime.now().timestamp() * 1000),
        "metadata": {"page": "/products"},
    },
    {
        "user_id": "user_001",
        "event_type": "PURCHASE",
        "timestamp": int(datetime.now().timestamp() * 1000),
        "metadata": {"product": "P123"},
    },
    {
        "user_id": "user_003",
        "event_type": "LOGOUT",
        "timestamp": int(datetime.now().timestamp() * 1000),
        "metadata": {"ip": "192.168.1.2"},
    },
    {
        "user_id": "user_004",
        "event_type": "EDIT_PROFILE",
        "timestamp": int(datetime.now().timestamp() * 1000),
        "metadata": {"ip": "192.168.1.3"},
    },
]

logger.info("=" * 60)
logger.info("Sending messages with Schema Registry validation...")
logger.info("=" * 60)

for event in mock_events:
    try:
        producer.produce(topic=CONFIG.TOPIC_NAME, key=event["user_id"], value=event, on_delivery=delivery_report)
        producer.poll(0)
    except KafkaException as e:
        logger.error(f"Failed to produce message: {e}")
producer.flush()

logger.info("=" * 60)
logger.info("All messages sent.")
logger.info("=" * 60)
