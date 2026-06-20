CREATE TABLE IF NOT EXISTS stock_price_events (
    id BIGSERIAL PRIMARY KEY,
    event_id VARCHAR(36) NOT NULL UNIQUE,
    symbol VARCHAR(16) NOT NULL,
    price NUMERIC(18, 6),
    day_high NUMERIC(18, 6),
    day_low NUMERIC(18, 6),
    open_price NUMERIC(18, 6),
    previous_close NUMERIC(18, 6),
    volume BIGINT,
    currency VARCHAR(8),
    exchange VARCHAR(32),
    source VARCHAR(64) NOT NULL DEFAULT 'yahoo_finance',
    event_time TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_stock_price_events_symbol_time
    ON stock_price_events (symbol, event_time DESC);

CREATE OR REPLACE VIEW latest_stock_prices AS
SELECT DISTINCT ON (symbol)
    symbol,
    price,
    day_high,
    day_low,
    open_price,
    previous_close,
    volume,
    currency,
    exchange,
    source,
    event_time,
    ingested_at
FROM stock_price_events
ORDER BY symbol, event_time DESC;

CREATE OR REPLACE VIEW arbitrage_signals AS
SELECT
    symbol,
    price,
    previous_close,
    CASE
        WHEN previous_close IS NULL OR previous_close = 0 THEN NULL
        ELSE ROUND(((price - previous_close) / previous_close) * 100, 4)
    END AS change_percent,
    event_time
FROM latest_stock_prices
WHERE price IS NOT NULL;
