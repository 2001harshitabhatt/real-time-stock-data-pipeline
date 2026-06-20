import os
from dotenv import load_dotenv

load_dotenv()
load_dotenv("dotenv")

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092",
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC",
    "stock-events",
)

POLL_INTERVAL = int(
    os.getenv("POLL_INTERVAL", "5")
)

STOCK_SYMBOLS = [
    symbol.strip()
    for symbol in os.getenv(
        "STOCK_SYMBOLS",
        "AAPL,MSFT"
    ).split(",")
    if symbol.strip()
]

EVENT_SOURCE = os.getenv(
    "EVENT_SOURCE",
    "yahoo_finance",
)
