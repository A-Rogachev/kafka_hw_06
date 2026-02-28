import logging
import sys
from pathlib import Path
from typing import Final

from confluent_kafka.deserializing_consumer import DeserializingConsumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.json_schema import JSONDeserializer
from confluent_kafka.serialization import StringDeserializer

from config import CONFIG, schema_registry_config
from schema import json_schema_str

sys.path.insert(0, str(Path(__file__).resolve().parent))

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)


GROUP_ID: Final[str] = "user-events-consumer-group"

schema_registry_client = SchemaRegistryClient(schema_registry_config)
json_deserializer = JSONDeserializer(
    json_schema_str,
    from_dict=lambda d, ctx: d,
    schema_registry_client=schema_registry_client,
)
string_deserializer = StringDeserializer("utf_8")


def create_consumer() -> DeserializingConsumer:
    conf = {
        "bootstrap.servers": CONFIG.BOOTSTRAP_SERVERS,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "SCRAM-SHA-512",
        "sasl.username": CONFIG.CONSUMER_USERNAME,
        "sasl.password": CONFIG.CONSUMER_PASSWORD,
        "ssl.ca.location": CONFIG.SSL_CA_LOCATION,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "key.deserializer": string_deserializer,
        "value.deserializer": json_deserializer,
    }
    return DeserializingConsumer(conf)


def consume_events():
    consumer = create_consumer()
    consumer.subscribe([CONFIG.TOPIC_NAME])
    logger.info("=" * 60)
    logger.info(f"Consumer started | Group: {GROUP_ID} | Topic: {CONFIG.TOPIC_NAME}")
    logger.info("=" * 60)
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                logger.error(f"Consumer error: {msg.error()}")
                continue
            key, event = msg.key(), msg.value()
            logger.info(f"Received | key={key} | partition={msg.partition()} | offset={msg.offset()} | value={event}")
            if isinstance(event, dict):
                logger.info(
                    f"User={event.get('user_id')} Event={event.get('event_type')} Timestamp={event.get('timestamp')}"
                )
    except KeyboardInterrupt:
        logger.info("Consumer stopped by user")
    finally:
        consumer.close()
        logger.info("Consumer closed")


if __name__ == "__main__":
    consume_events()
