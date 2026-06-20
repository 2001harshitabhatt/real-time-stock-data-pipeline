import signal
import sys
import time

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
        "Stock ingestion service started for symbols: %s",
        ",".join(STOCK_SYMBOLS),
    )

    while running:

        for symbol in STOCK_SYMBOLS:

            try:

                stock = yahoo.fetch_stock(symbol)

                producer.publish(
                    KAFKA_TOPIC,
                    stock,
                )

                logger.info(
                    "Fetched %s at %s",
                    stock["symbol"],
                    stock["price"],
                )

            except Exception as ex:

                logger.exception(
                    f"Error processing {symbol}: {ex}"
                )

        time.sleep(POLL_INTERVAL)

    producer.close()

    logger.info("Service stopped")

    sys.exit(0)


if __name__ == "__main__":
    main()
