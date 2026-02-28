import json
import logging
import os
import random
import time
import uuid
from typing import Final, TypedDict

import pika
from src.const import AVAILABLE_URLS, MAX_SESSION_ID, MAX_USER_ID, MIN_SESSION_ID, MIN_USER_ID

logging.basicConfig(level=logging.WARNING, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", 5672))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "guest")
RABBITMQ_PASSWORD = os.getenv("RABBITMQ_PASSWORD", "guest")
QUEUE_NAME: Final[str] = "clicks"


class StatisticClickEvent(TypedDict):
    user_id: int
    page: str
    timestamp: int
    session_id: str
    uuid: str


def create_sample_event() -> StatisticClickEvent:
    return {
        "user_id": random.randint(MIN_USER_ID, MAX_USER_ID),
        "page": random.choice(AVAILABLE_URLS),
        "timestamp": int(time.time()),
        "session_id": f"sess_{random.randint(MIN_SESSION_ID, MAX_SESSION_ID)}",
        "uuid": str(uuid.uuid4()),
    }


def generate_events():
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASSWORD)
    parameters = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=credentials,
        heartbeat=600,
        blocked_connection_timeout=300,
    )
    try:
        connection = pika.BlockingConnection(parameters)
        channel = connection.channel()
        channel.queue_declare(queue=QUEUE_NAME, durable=True)
        logger.info("Connected to RabbitMQ. Sending events to queue '%s'...", QUEUE_NAME)
        logger.info("Press Ctrl+C to stop")

        count = 0
        while True:
            event = create_sample_event()
            message = json.dumps(event)
            channel.basic_publish(
                exchange="",
                routing_key=QUEUE_NAME,
                body=message,
                properties=pika.BasicProperties(delivery_mode=2, content_type="application/json"),
            )
            count += 1
            logger.info("Sent event #%d: %s", count, message)
            time.sleep(random.uniform(0.5, 2.0))
    except KeyboardInterrupt:
        logger.info("\nStopped by user")
    except Exception as e:
        logger.error("Error: %s", e)
    finally:
        if connection and not connection.is_closed:
            connection.close()
            logger.info("Connection closed")
            logger.info("Total events sent: %d", count)


if __name__ == "__main__":
    generate_events()
