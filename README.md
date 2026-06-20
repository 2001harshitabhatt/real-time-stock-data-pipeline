# Real-Time Market Stock Data Pipeline

A scalable real-time financial data engineering pipeline that ingests live stock market data from Yahoo Finance, transforms it into structured Kafka event streams, processes the stream with Spark, stores normalized market events in PostgreSQL, exposes query APIs through Spring Boot, and visualizes the latest prices in an Angular dashboard.

## Architecture

```text
Yahoo Finance API
        |
Python Data Ingestion Service
        |
Kafka Topic: stock-events
        |
Spark Structured Streaming
        |
PostgreSQL Storage Layer
        |
Spring Boot REST API
        |
Angular Dashboard
```

## Services

| Service | Purpose | Port |
| --- | --- | --- |
| `zookeeper` | Kafka coordination | `2181` |
| `kafka` | Event broker for stock events | `9092` |
| `postgres` | Market event storage and views | `5432` |
| `ingestion-service` | Polls Yahoo Finance and publishes events | internal |
| `spark-streaming` | Reads Kafka events and writes PostgreSQL rows | internal |
| `springboot-api` | REST API for latest prices, history, and signals | `8080` |
| `angular-dashboard` | Browser dashboard | `4200` |

## Data Model

The pipeline writes immutable records to `stock_price_events`.

Important fields:

- `event_id`
- `symbol`
- `price`
- `day_high`
- `day_low`
- `open_price`
- `previous_close`
- `volume`
- `currency`
- `exchange`
- `source`
- `event_time`
- `ingested_at`

PostgreSQL also creates:

- `latest_stock_prices`: latest event per stock symbol.
- `arbitrage_signals`: simple percentage move from previous close.

## Run Locally

From this project directory:

```bash
cp .env.example .env
docker compose up --build
```

If your Docker installation uses the legacy Compose binary:

```bash
docker-compose up --build
```

The first startup can take a few minutes because Docker builds the Python, Spark, Spring Boot, and Angular images.

Open:

- Dashboard: http://localhost:4200
- API health: http://localhost:8080/api/health
- Latest prices: http://localhost:8080/api/stocks/latest
- Arbitrage signals: http://localhost:8080/api/arbitrage/signals

## Configuration

Copy `.env.example` to `.env` and adjust values as needed.

```env
KAFKA_TOPIC=stock-events
POLL_INTERVAL=15
STOCK_SYMBOLS=AAPL,MSFT,GOOG,AMZN,TSLA,NVDA,META
POSTGRES_DB=market_data
POSTGRES_USER=market_user
POSTGRES_PASSWORD=market_password
```

For local Python-only runs, the ingestion service also reads `ingestion-service/dotenv`.

## API Endpoints

```http
GET /api/health
GET /api/stocks/latest
GET /api/stocks/{symbol}/history?limit=50
GET /api/arbitrage/signals
```

## Development Notes

Run only infrastructure:

```bash
docker compose up kafka postgres
```

Use `docker-compose` instead of `docker compose` if that is the binary available on your machine.

Run the ingestion service locally:

```bash
cd ingestion-service
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python app.py
```

Inspect Kafka messages:

```bash
docker exec -it stock-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic stock-events \
  --from-beginning
```

Query PostgreSQL:

```bash
docker exec -it stock-postgres psql -U market_user -d market_data
SELECT * FROM latest_stock_prices;
```

## Project Layout

```text
.
├── angular-dashboard     # Angular UI served through Nginx
├── ingestion-service     # Python Yahoo Finance to Kafka producer
├── spark-streaming       # Spark Structured Streaming Kafka consumer
├── springboot-api        # Spring Boot REST API
├── sql                   # PostgreSQL schema and views
└── docker-compose.yml    # Full local stack
```
