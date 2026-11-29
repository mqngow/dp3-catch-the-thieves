import logging
import os

import redis
from quixstreams import Application

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

KAFKA_BROKER = os.environ["KAFKA_BROKER"]  # set in docker-compose.yml, e.g. redpanda-dp3:9092


def run():
    """Consume swipes from Kafka and detect fraud (not yet written)."""
    app = Application(broker_address=KAFKA_BROKER, consumer_group="fraud-detectors")
    pass


if __name__ == "__main__":
    logging.info("consumer starting, broker=%s, redis=%s", KAFKA_BROKER, os.environ.get("REDIS_HOST"))
    run()
    logging.info("consumer finished")
