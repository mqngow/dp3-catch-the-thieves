import os

import websocket
from quixstreams import Application

KAFKA_BROKER = os.environ["KAFKA_BROKER"]  # set in docker-compose.yml, e.g. redpanda-dp3:9092


def run():
    app = Application(broker_address=KAFKA_BROKER)
    pass


if __name__ == "__main__":
    run()
