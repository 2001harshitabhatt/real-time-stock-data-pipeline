import json

from kafka import KafkaProducer

from config import (
    KAFKA_BOOTSTRAP_SERVERS,
)

from logger import logger


class StockProducer:

    def __init__(self):

        self.producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode(
                "utf-8"
            ),
            retries=5,
        )

    def publish(self, topic, event):

        self.producer.send(topic, value=event)

        self.producer.flush()

        logger.info(
            f"Published : {event['symbol']}"
        )

    def close(self):

        self.producer.close()