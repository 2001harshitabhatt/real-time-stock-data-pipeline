# ingestion-service/app.py
import signal
import sys
import time
from typing import Optional

from config import (
    KAFKA_TOPIC,
    POLL_INTERVAL,
    STOCK_SYMBOLS,
)

from logger import logger

from producer import StockProducer

from yahoo_client import YahooFinanceClient


running = True


def shutdown(sig, frame):
    global running
    logger.info("Shutting down ingestion service...")
    running = False


signal.signal(signal.SIGINT, shutdown)
signal.signal(signal.SIGTERM, shutdown)


def main():
    producer = StockProducer()
    yahoo = YahooFinanceClient()

    logger.info(
        "Stock ingestion service started — monitoring %d symbols: %s",
        len(STOCK_SYMBOLS),
        ",".join(STOCK_SYMBOLS),
    )

    while running:
        cycle_start = time.time()
        success_count = 0
        failure_count = 0

        for symbol in STOCK_SYMBOLS:
            try:
                # fetch_stock now returns None on failure instead of raising
                stock = yahoo.fetch_stock(symbol)

                if stock is None:
                    failure_count += 1
                    logger.warning(f"Skipping {symbol} - fetch returned None")
                    continue

                # Publish to Kafka
                producer.publish(
                    KAFKA_TOPIC,
                    stock,
                )

                logger.debug(
                    "Fetched %s at %s",
                    stock["symbol"],
                    stock["price"],
                )
                success_count += 1

            except Exception as ex:
                failure_count += 1
                logger.exception(
                    f"Unexpected error processing {symbol}: {ex}"
                )

        # Log throughput metrics for this poll cycle
        cycle_elapsed = time.time() - cycle_start
        logger.info(
            "Cycle complete: %d success, %d failure, elapsed=%.2fs, rate=%.1f events/sec",
            success_count,
            failure_count,
            cycle_elapsed,
            success_count / cycle_elapsed if cycle_elapsed > 0 else 0
        )

        # Log producer throughput
        producer.log_throughput()

        time.sleep(POLL_INTERVAL)

    producer.close()
    logger.info("Service stopped")
    sys.exit(0)


if __name__ == "__main__":
    main()