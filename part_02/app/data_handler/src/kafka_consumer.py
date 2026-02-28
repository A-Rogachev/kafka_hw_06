import json
import logging
import os
import signal
import sys
from datetime import datetime
from typing import Literal, TypedDict

from kafka import KafkaConsumer
from kafka.errors import KafkaError

h = logging.StreamHandler()
h.setLevel(logging.INFO)
logger = logging.getLogger("mylogger")
logger.propagate = False
logger.setLevel(logging.INFO)
logger.addHandler(h)


KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9093")
KAFKA_TOPIC = "user-clicks"
CONSUMER_GROUP = "click-analytics"


class KafkaClickMessage(TypedDict):
    user_id: int
    page: str
    timestamp: int
    source: Literal["web", "queue"]


class ClicksConsumer:
    def __init__(self, bootstrap_servers: list[str], topic: str, group_id: str):
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.group_id = group_id
        self.consumer: KafkaConsumer | None = None
        self.running = False
        self.stats = {"web": 0, "queue": 0, "total": 0, "errors": 0}

    def connect(self):
        try:
            self.consumer = KafkaConsumer(
                self.topic,
                bootstrap_servers=self.bootstrap_servers,
                group_id=self.group_id,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                consumer_timeout_ms=1000,
            )
            logger.info("Connected to Kafka: %s", self.bootstrap_servers)
            logger.info("Subscribed to topic: %s", self.topic)
            logger.info("Consumer group: %s", self.group_id)
            return True
        except KafkaError as e:
            logger.error("Failed to connect to Kafka: %s", e)
            return False

    def process_message(self, message):
        """Обрабатывает одно сообщение."""
        try:
            data: KafkaClickMessage = message.value
            source: Literal["web", "queue"] = data.get("source", "unknown")  # type: ignore
            self.stats["total"] += 1
            if source in self.stats:
                self.stats[source] += 1
            logger.info(
                "Message [source: %s | user: %s | page= %s | time: %s",
                source.ljust(6),
                str(data["user_id"]).ljust(6),
                data["page"].ljust(20),
                datetime.fromtimestamp(data["timestamp"]).strftime("%Y-%m-%d %H:%M:%S"),
            )
        except Exception as e:
            self.stats["errors"] += 1
            logger.error("Error processing message: %s", e)

    def consume(self):
        if not self.consumer:
            logger.error("Consumer not connected")
            return

        self.running = True
        logger.info("=" * 60)
        logger.info("Starting to consume messages...")
        logger.info("Press Ctrl+C to stop")
        logger.info("=" * 60)

        try:
            while self.running:
                try:
                    message_batch = self.consumer.poll(timeout_ms=1000)
                    for _, messages in message_batch.items():
                        for message in messages:
                            self.process_message(message)
                except StopIteration:
                    continue
                except Exception as e:
                    logger.error("Error in consume loop: %s", e)
                    self.stats["errors"] += 1
        except KeyboardInterrupt:
            logger.info("\nStopping consumer...")
        finally:
            self.stop()

    def stop(self):
        self.running = False
        if self.consumer:
            self.consumer.close()
            logger.info("Consumer closed")

        logger.info("=" * 60)
        logger.info("Final Statistics:")
        logger.info("  Total messages: %d", self.stats["total"])
        logger.info("  From web: %d", self.stats["web"])
        logger.info("  From queue: %d", self.stats["queue"])
        logger.info("  Errors: %d", self.stats["errors"])
        logger.info("=" * 60)


def signal_handler(sig, frame):
    logger.info("\nReceived signal %s, shutting down...", sig)
    sys.exit(0)


def consume_messages():
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    consumer = ClicksConsumer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        topic=KAFKA_TOPIC,
        group_id=CONSUMER_GROUP,
    )
    if consumer.connect():
        consumer.consume()
    else:
        logger.error("Failed to start consumer")
        sys.exit(1)


if __name__ == "__main__":
    consume_messages()
