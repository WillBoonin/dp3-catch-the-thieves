import os

import redis
from quixstreams import Application


KAFKA_BROKER = os.environ["KAFKA_BROKER"]  # set in docker-compose.yml, e.g. redpanda:9092


def run():
    app = Application(broker_address=KAFKA_BROKER, consumer_group="fraud-detectors")
    pass


if __name__ == "__main__":
    run()
