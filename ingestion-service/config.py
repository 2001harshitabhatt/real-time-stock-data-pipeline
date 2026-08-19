# ingestion-service/config.py
import os
from dotenv import load_dotenv

# Loads .env from the project root — useful for local `python app.py` runs.
# In Docker, all vars are injected by docker-compose environment: blocks.
load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092",
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC",
    "stock-events",
)

# Poll every 5 s → 50 symbols × 1 event = ~10 events/sec steady-state
POLL_INTERVAL = int(
    os.getenv("POLL_INTERVAL", "5")
)

# Retry configuration for Yahoo Finance API calls
MAX_RETRY_ATTEMPTS = int(os.getenv("MAX_RETRY_ATTEMPTS", "3"))
RETRY_MIN_WAIT = int(os.getenv("RETRY_MIN_WAIT", "2"))
RETRY_MAX_WAIT = int(os.getenv("RETRY_MAX_WAIT", "10"))

# 50 symbols — sourced from Yahoo Finance (NYSE + NASDAQ blue-chips)
_DEFAULT_SYMBOLS = (
    "AAPL,MSFT,GOOGL,AMZN,META,TSLA,NVDA,"
    "JPM,V,JNJ,WMT,PG,UNH,HD,DIS,MA,"
    "BAC,NFLX,ADBE,CRM,PFE,TMO,ABT,ACN,"
    "DHR,COST,AVGO,NKE,TXN,NEE,LIN,HON,"
    "PM,IBM,QCOM,INTU,AMGN,LOW,SBUX,GS,"
    "CAT,RTX,SPGI,ELV,AXP,MS,BLK,PGR,"
    "UNP,INTC"
)

STOCK_SYMBOLS = [
    symbol.strip()
    for symbol in os.getenv(
        "STOCK_SYMBOLS",
        _DEFAULT_SYMBOLS,
    ).split(",")
    if symbol.strip()
]

EVENT_SOURCE = os.getenv(
    "EVENT_SOURCE",
    "yahoo_finance",
)