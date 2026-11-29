import logging
import os

import websocket
from quixstreams import Application

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

KAFKA_BROKER = os.environ["KAFKA_BROKER"]  # set in docker-compose.yml, e.g. redpanda-dp3:9092


def run():
    """Read the WebSocket stream and publish each message to Kafka (not yet written)."""
    app = Application(broker_address=KAFKA_BROKER)
    pass


if __name__ == "__main__":
    logging.info("producer starting, broker=%s", KAFKA_BROKER)
    run()
    logging.info("producer finished")
