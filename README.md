# Real-Time Market Stock Data Pipeline

A scalable real-time financial data engineering pipeline that ingests live stock market data from Yahoo Finance for 50 symbols, streams events through Apache Kafka with a Dead Letter Queue (DLQ), processes micro-batches with Apache Spark Structured Streaming with sub-2-second latency and exactly-once idempotent writes, stores normalized market events in PostgreSQL, exposes query APIs through Spring Boot, and visualizes live prices and 15-pair arbitrage signals in an Angular dashboard.

## Technology Stack & Versions

| Layer | Component | Version | Description |
| --- | --- | --- | --- |
| **Ingestion** | Python | `3.12-slim` | Core ingestion runtime |
| | `yfinance` | `0.2.65` | Yahoo Finance market data client (`fast_info`) |
| | `tenacity` | `9.1.2` (`>=8.2.3`) | Exponential retry wrapper with backoff (2s–10s) |
| | `kafka-python` | `2.2.15` | Kafka message producer |
| | `pandas` | `2.3.1` | Data transformation and normalization |
| | `python-dotenv` | `1.1.1` | Environment variable loader |
| **Broker** | Apache Kafka | `7.6.1` (Confluent) | Distributed event streaming broker (`stock-events`, `stock-events-dlq`) |
| | Apache Zookeeper | `7.6.1` (Confluent) | Cluster coordination and metadata store |
| **Processing** | Apache Spark | `3.5.1` (PySpark) | Real-time Structured Streaming engine (2s micro-batch) |
| | Spark Kafka Connector | `3.5.1` (`2.12`) | Streaming consumer for Kafka topic offsets |
| | PostgreSQL JDBC | `42.7.3` | High-throughput JDBC sink connection |
| | `psycopg2-binary` | `2.9.9` | Direct connection for idempotent merge/conflict writes |
| **Storage** | PostgreSQL | `16-alpine` | Relational streaming data store & analytical views |
| **Backend API** | Java | `17` / `21` (LTS) | Backend execution runtime |
| | Spring Boot | `3.3.2` | High-performance enterprise REST API |
| | Spring Starter JDBC | `3.3.2` | Direct SQL access via `JdbcTemplate` |
| | Spring Starter Web | `3.3.2` | RESTful API controller layer |
| **Presentation** | Angular | `18.2.0` | Standalone component UI framework |
| | TypeScript | `~5.5.4` | Strictly typed frontend application logic |
| | RxJS | `~7.8.1` | Reactive event polling and multicasting |
| | Nginx | `alpine` | High-performance static web server |
| **Orchestration** | Docker & Docker Compose | `Compose v2` | Containerized microservice deployment |

## Architecture

```text
Yahoo Finance API (50 symbols)
        |
Python Data Ingestion Service (StockDataValidator + Tenacity Retries)
        |
Kafka Topics: stock-events (Main)  --->  stock-events-dlq (Dead Letter Queue)
        |
Spark Structured Streaming (Validation + Deduplication + Idempotent Writes)
        |
PostgreSQL Storage Layer (stock_price_events, stock_ohlcv_1m, Views)
        |
Spring Boot REST API (JdbcTemplate)
        |
Angular Dashboard (5s Reactive Poll)
```

## Services

| Service | Purpose | Port |
| --- | --- | --- |
| `zookeeper` | Kafka coordination | `2181` |
| `kafka` | Event broker for stock events and DLQ | `9092` |
| `postgres` | Market event storage, time-series tables, and analytical views | `5432` |
| `ingestion-service` | Polls Yahoo Finance (50 symbols) and publishes events | internal |
| `spark-streaming` | Reads Kafka stream, validates, and writes PostgreSQL rows (sub-2s latency) | internal |
| `springboot-api` | REST API for latest prices, history, and arbitrage signals | `8080` |
| `angular-dashboard` | Browser dashboard with live tabular quotes and arbitrage alerts | `4200` |

## Data Model

The pipeline writes immutable records to `stock_price_events` with an enforced `UNIQUE (event_id)` constraint for idempotent writes.

Important fields:

- `event_id` (UUID unique event identifier)
- `symbol` (e.g., AAPL, MSFT, GOOGL)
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

- `latest_stock_prices`: `DISTINCT ON (symbol)` latest snapshot across all 50 symbols.
- `arbitrage_signals`: Cross-asset relative strength and spread computation across 15 trading pairs.
- `stock_ohlcv_1m`: Pre-aggregated 1-minute OHLCV candles for downstream time-series analytics.

## Run Locally

From this project directory:

```bash
docker compose up --build
```

No `.env` file is required — all services contain built-in default configuration in `docker-compose.yml`.

The first startup can take a few minutes because Docker builds the custom Python, Spark, Spring Boot, and Angular images.

Open:

- Dashboard: http://localhost:4200
- API health: http://localhost:8080/api/health
- Latest prices (50 symbols): http://localhost:8080/api/stocks/latest
- Arbitrage signals (15 pairs): http://localhost:8080/api/arbitrage/signals
- Symbol history: http://localhost:8080/api/stocks/AAPL/history?limit=50

## Configuration

All configuration is pre-configured with defaults. To override values locally, copy `.env.example` to `.env`:

```env
# Ingestion service
POLL_INTERVAL=5
STOCK_SYMBOLS=AAPL,MSFT,GOOGL,AMZN,META,TSLA,NVDA,JPM,V,JNJ,WMT,PG,UNH,HD,DIS,MA,BAC,NFLX,ADBE,CRM,PFE,TMO,ABT,ACN,DHR,COST,AVGO,NKE,TXN,NEE,LIN,HON,PM,IBM,QCOM,INTU,AMGN,LOW,SBUX,GS,CAT,RTX,SPGI,ELV,AXP,MS,BLK,PGR,UNP,INTC

# Kafka
KAFKA_TOPIC=stock-events

# Spark streaming
TRIGGER_INTERVAL=2 seconds

# PostgreSQL
POSTGRES_DB=market_data
POSTGRES_USER=market_user
POSTGRES_PASSWORD=market_password
```

## API Endpoints

```http
GET /api/health
GET /api/stocks/latest
GET /api/stocks/{symbol}/history?limit=50
GET /api/arbitrage/signals
```

## Development Notes

Run only core infrastructure:

```bash
docker compose up kafka postgres
```

Run the ingestion service locally:

```bash
cd ingestion-service
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python app.py
```

Inspect live Kafka market events:

```bash
docker exec -it stock-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic stock-events \
  --from-beginning
```

Inspect Dead Letter Queue (DLQ) for rejected records:

```bash
docker exec -it stock-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic stock-events-dlq \
  --from-beginning
```

Query PostgreSQL and verify deduplication:

```bash
docker exec -it stock-postgres psql -U market_user -d market_data
SELECT COUNT(*) FROM stock_price_events;
SELECT * FROM latest_stock_prices;
SELECT * FROM arbitrage_signals;
```

Run the automated deduplication verification script:

```bash
docker exec -i stock-postgres psql -U market_user -d market_data < sql/0003_verify_dedup.sql
```

## Project Layout

```text
.
├── angular-dashboard/        # Angular 18 Standalone UI + Nginx
├── ingestion-service/        # Python 3.12 Yahoo Finance poller + Tenacity retries
├── spark-streaming/          # PySpark 3.5.1 Structured Streaming processor + DLQ
│   ├── stream_processor.py   # Main PySpark streaming application
│   ├── postgres_writer.py    # Idempotent PostgreSQL writer
│   └── idempotent_writer.py  # Validation and micro-batch wrapper
├── springboot-api/           # Spring Boot 3.3.2 + JdbcTemplate REST API
├── sql/                      # PostgreSQL schema, migrations, & views
│   ├── init.sql              # Base schema, tables, and views
│   ├── 0001_add_unique_event_id.sql
│   ├── 0002_create_dedup_index.sql
│   └── 0003_verify_dedup.sql
├── ARCHITECTURE.md           # In-depth architectural documentation
├── BUILD_AND_RUN_STEPS.md    # Step-by-step runbook & verification guide
├── docker-compose.yml        # Multi-container orchestration
└── README.md                 # Project overview and tech stack specification
```
