import json
import time

from kafka import KafkaProducer

from config import (
    KAFKA_BOOTSTRAP_SERVERS,
)

from logger import logger


class StockProducer:

    def __init__(self):
        self.producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            key_serializer=lambda v: v.encode("utf-8"),
            value_serializer=lambda v: json.dumps(v).encode(
                "utf-8"
            ),
            retries=5,
            # batch 50 events together; max 100 ms wait before flush
            linger_ms=100,
            batch_size=32768,  # 32 KB batches
        )
        # throughput tracking
        self._batch_start: float = time.monotonic()
        self._batch_events: int = 0

    def publish(self, topic, event):
        self.producer.send(
            topic,
            key=event["symbol"],
            value=event,
        )
        self._batch_events += 1
        logger.info(f"Published : {event['symbol']}")

    def log_throughput(self):
        """Call once per poll cycle to emit an events/sec metric."""
        elapsed = time.monotonic() - self._batch_start
        if elapsed > 0:
            eps = self._batch_events / elapsed
            logger.info(
                "Throughput: %d events in %.2fs => %.1f events/sec",
                self._batch_events,
                elapsed,
                eps,
            )
        # reset for next cycle
        self._batch_start = time.monotonic()
        self._batch_events = 0

    def close(self):
        self.producer.flush()
        self.producer.close()
