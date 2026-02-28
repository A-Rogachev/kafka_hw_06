from collections import OrderedDict

from dotenv import dotenv_values

config: OrderedDict = dotenv_values("env.example")


class CONFIG:
    PRODUCER_USERNAME = config.get("KAFKA_PRODUCER_USERNAME")
    PRODUCER_PASSWORD = config.get("KAFKA_PRODUCER_PASSWORD")
    CONSUMER_USERNAME = config.get("KAFKA_CONSUMER_USERNAME")
    CONSUMER_PASSWORD = config.get("KAFKA_CONSUMER_PASSWORD")
    SCHEMA_REGISTRY_URL = config.get("SCHEMA_REGISTRY_URL")
    SSL_CA_LOCATION = config.get("SSL_CA_LOCATION")
    BOOTSTRAP_SERVERS = config.get("BOOTSTRAP_SERVERS")
    TOPIC_NAME = config.get("TOPIC_NAME")


schema_registry_config = {
    "url": CONFIG.SCHEMA_REGISTRY_URL,
    "basic.auth.user.info": f"{CONFIG.PRODUCER_USERNAME}:{CONFIG.PRODUCER_PASSWORD}",
    "ssl.ca.location": CONFIG.SSL_CA_LOCATION,
}
