-- ============================================================
-- Real-Time Market Stock Data Pipeline — PostgreSQL Schema
-- ============================================================

-- ----------------------------------------------------------
-- 1. Raw streaming events (persisted by Spark Structured Streaming)
-- ----------------------------------------------------------
CREATE TABLE IF NOT EXISTS stock_price_events (
    id             BIGSERIAL PRIMARY KEY,
    event_id       VARCHAR(36)    NOT NULL UNIQUE,
    symbol         VARCHAR(16)    NOT NULL,
    price          NUMERIC(18, 6),
    day_high       NUMERIC(18, 6),
    day_low        NUMERIC(18, 6),
    open_price     NUMERIC(18, 6),
    previous_close NUMERIC(18, 6),
    volume         BIGINT,
    currency       VARCHAR(8),
    exchange       VARCHAR(32),
    source         VARCHAR(64)    NOT NULL DEFAULT 'yahoo_finance',
    event_time     TIMESTAMPTZ    NOT NULL,
    ingested_at    TIMESTAMPTZ    NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_stock_price_events_symbol_time
    ON stock_price_events (symbol, event_time DESC);

CREATE INDEX IF NOT EXISTS idx_stock_price_events_ingested_at
    ON stock_price_events (ingested_at DESC);

-- ----------------------------------------------------------
-- 2. Latest price per symbol (used by the arbitrage view)
-- ----------------------------------------------------------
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

-- ----------------------------------------------------------
-- 3. Historical OHLCV aggregates (minute-level buckets)
--    Enables downstream time-series analytics consumption.
-- ----------------------------------------------------------
CREATE TABLE IF NOT EXISTS stock_ohlcv_1m (
    id             BIGSERIAL PRIMARY KEY,
    symbol         VARCHAR(16)    NOT NULL,
    bucket         TIMESTAMPTZ    NOT NULL,   -- truncated to minute
    open           NUMERIC(18, 6),
    high           NUMERIC(18, 6),
    low            NUMERIC(18, 6),
    close          NUMERIC(18, 6),
    volume         BIGINT,
    event_count    INT            NOT NULL DEFAULT 1,
    UNIQUE (symbol, bucket)
);

CREATE INDEX IF NOT EXISTS idx_ohlcv_symbol_bucket
    ON stock_ohlcv_1m (symbol, bucket DESC);

-- ----------------------------------------------------------
-- 4. Arbitrage signals across 15 cross-asset trading pairs
--
--    Pairs are grouped by sector / relationship:
--      Tech rivalry  : AAPL/MSFT, GOOGL/META, AMZN/META,
--                      NVDA/INTC, ADBE/CRM, QCOM/INTC
--      Finance       : JPM/GS, JPM/MS, GS/MS, BAC/JPM, V/MA, AXP/V
--      Consumer      : WMT/COST, HD/LOW, NKE/SBUX
--
--    Spread        = price_a - price_b
--    change_pct    = % move from previous_close for each leg
--    signal        = 'BUY_A'  when spread is unusually wide (a cheap vs b)
--                  = 'BUY_B'  when spread is unusually narrow (b cheap vs a)
--                  = 'NEUTRAL' otherwise
-- ----------------------------------------------------------
CREATE OR REPLACE VIEW arbitrage_signals AS
WITH pairs (pair_id, leg_a, leg_b) AS (
    VALUES
        -- Tech rivalry (6 pairs)
        (1,  'AAPL',  'MSFT'),
        (2,  'GOOGL', 'META'),
        (3,  'AMZN',  'META'),
        (4,  'NVDA',  'INTC'),
        (5,  'ADBE',  'CRM'),
        (6,  'QCOM',  'INTC'),
        -- Finance (6 pairs)
        (7,  'JPM',   'GS'),
        (8,  'JPM',   'MS'),
        (9,  'GS',    'MS'),
        (10, 'BAC',   'JPM'),
        (11, 'V',     'MA'),
        (12, 'AXP',   'V'),
        -- Consumer (3 pairs)
        (13, 'WMT',   'COST'),
        (14, 'HD',    'LOW'),
        (15, 'NKE',   'SBUX')
),
prices AS (
    SELECT
        symbol,
        price,
        previous_close,
        CASE
            WHEN previous_close IS NULL OR previous_close = 0 THEN NULL
            ELSE ROUND(((price - previous_close) / previous_close) * 100, 4)
        END AS change_pct,
        event_time
    FROM latest_stock_prices
    WHERE price IS NOT NULL
)
SELECT
    p.pair_id,
    p.leg_a                                             AS symbol_a,
    p.leg_b                                             AS symbol_b,
    a.price                                             AS price_a,
    b.price                                             AS price_b,
    ROUND(a.price - b.price, 4)                         AS spread,
    a.change_pct                                        AS change_pct_a,
    b.change_pct                                        AS change_pct_b,
    ROUND(COALESCE(a.change_pct, 0) -
          COALESCE(b.change_pct, 0), 4)                 AS relative_strength,
    CASE
        WHEN (a.change_pct - b.change_pct) >  0.5 THEN 'BUY_B'   -- a ran hot, b lagging
        WHEN (a.change_pct - b.change_pct) < -0.5 THEN 'BUY_A'   -- b ran hot, a lagging
        ELSE 'NEUTRAL'
    END                                                 AS signal,
    GREATEST(a.event_time, b.event_time)                AS signal_time
FROM pairs p
JOIN prices a ON a.symbol = p.leg_a
JOIN prices b ON b.symbol = p.leg_b;
