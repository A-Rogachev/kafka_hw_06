import logging
import sys
import time
from functools import partial

import redis
import requests
from src.cleaner import clear_flow
from src.config import CONFIGS, NIFI_URL, REDIS_HOST, REDIS_PORT
from src.utils import create_connection, create_processor, set_auto_terminated, setup_processor, start_processor

logger = logging.getLogger("configurator")
if not logger.handlers:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter("%(asctime)s - %(levelname)s - %(message)s"))
    logger.addHandler(handler)
logger.setLevel(logging.INFO)
logger.propagate = False

pause = partial(time.sleep, 0.25)


def main():
    while True:
        try:
            requests.get(f"{NIFI_URL}/nifi-api/access", timeout=3)
            logger.info("NiFi is available")
        except requests.exceptions.ConnectionError:
            logger.error("Cannot connect to %s", NIFI_URL)
            time.sleep(1)
            continue
        else:
            break

    redis_client = redis.Redis(host=REDIS_HOST, port=int(REDIS_PORT), db=0)
    if redis_client.get("initialized_nifi_flow"):
        logger.info("NiFi flow is already initialized. Exiting.")
        sys.exit(0)

    try:
        redis_client.set("initialized_nifi_flow", "true")
        proc_http = create_processor(CONFIGS["http_listener"])
        proc_mq = create_processor(CONFIGS["queue_listener"])
        proc_source_web = create_processor(CONFIGS["jolt_web"])
        proc_source_queue = create_processor(CONFIGS["jolt_queue"])
        proc_kafka = create_processor(CONFIGS["kafka_publisher"])
        logger.info("Processors created.")
        pause()

        rev_http = setup_processor(proc_http["id"], CONFIGS["http_listener"], proc_http["revision"])
        rev_mq = setup_processor(proc_mq["id"], CONFIGS["queue_listener"], proc_mq["revision"])
        rev_source_web = setup_processor(proc_source_web["id"], CONFIGS["jolt_web"], proc_source_web["revision"])
        rev_source_queue = setup_processor(
            proc_source_queue["id"], CONFIGS["jolt_queue"], proc_source_queue["revision"]
        )
        rev_kafka = setup_processor(proc_kafka["id"], CONFIGS["kafka_publisher"], proc_kafka["revision"])
        rev_source_web = set_auto_terminated(proc_source_web["id"], ["failure"], rev_source_web)
        rev_source_queue = set_auto_terminated(proc_source_queue["id"], ["failure"], rev_source_queue)
        rev_kafka = set_auto_terminated(proc_kafka["id"], ["success", "failure"], rev_kafka)
        logger.info("Processors configured.")
        pause()

        create_connection(proc_http["id"], proc_source_web["id"])
        create_connection(proc_mq["id"], proc_source_queue["id"])
        create_connection(proc_source_queue["id"], proc_kafka["id"])
        create_connection(proc_source_web["id"], proc_kafka["id"])
        logger.info("Connections created.")
        pause()

        start_processor(proc_kafka["id"], rev_kafka)
        start_processor(proc_source_web["id"], rev_source_web)
        start_processor(proc_http["id"], rev_http)
        start_processor(proc_mq["id"], rev_mq)
        start_processor(proc_source_queue["id"], rev_source_queue)
    except Exception as e:
        logger.error("Error setting up NiFi flow: %s", e)
        clear_flow()
        sys.exit(1)

    logger.info("Processors started.")
    logger.info("=" * 60)
    logger.info("NiFi flow is set up and running.")
    logger.info("Endpoint for sending data:")
    logger.info(
        f"   POST http://localhost:{CONFIGS['http_listener']['properties']['Listening Port']}"
        f"/{CONFIGS['http_listener']['properties']['Base Path']}"
    )
    logger.info("Data will be sent to Kafka:")
    logger.info(f"   Server: {CONFIGS['kafka_publisher']['properties']['bootstrap.servers']}")
    logger.info(f"   Topic: {CONFIGS['kafka_publisher']['properties']['topic']}")
    logger.info("=" * 60)


if __name__ == "__main__":
    main()
