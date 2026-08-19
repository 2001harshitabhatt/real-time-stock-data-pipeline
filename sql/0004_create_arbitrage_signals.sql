-- =============================================================================
-- ARBITRAGE SIGNALS VIEW
-- =============================================================================

CREATE OR REPLACE VIEW arbitrage_signals AS
WITH latest_prices AS (
    SELECT DISTINCT ON (symbol)
        symbol,
        price,
        event_time
    FROM stock_price_events
    ORDER BY symbol, event_time DESC
),
trading_pairs AS (
    SELECT 'AAPL' AS symbol_a, 'MSFT' AS symbol_b, 'Tech' AS sector UNION ALL
    SELECT 'GOOGL', 'META', 'Tech' UNION ALL
    SELECT 'AMZN', 'META', 'Tech' UNION ALL
    SELECT 'NVDA', 'INTC', 'Tech' UNION ALL
    SELECT 'ADBE', 'CRM', 'Tech' UNION ALL
    SELECT 'QCOM', 'INTC', 'Tech' UNION ALL
    SELECT 'JPM', 'GS', 'Finance' UNION ALL
    SELECT 'JPM', 'MS', 'Finance' UNION ALL
    SELECT 'GS', 'MS', 'Finance' UNION ALL
    SELECT 'BAC', 'JPM', 'Finance' UNION ALL
    SELECT 'V', 'MA', 'Finance' UNION ALL
    SELECT 'AXP', 'V', 'Finance' UNION ALL
    SELECT 'WMT', 'COST', 'Consumer' UNION ALL
    SELECT 'HD', 'LOW', 'Consumer' UNION ALL
    SELECT 'NKE', 'SBUX', 'Consumer'
)
SELECT 
    tp.sector,
    tp.symbol_a,
    tp.symbol_b,
    COALESCE(pc_a.price, 0) AS price_a,
    COALESCE(pc_b.price, 0) AS price_b,
    0.0 AS change_pct_a,
    0.0 AS change_pct_b,
    0.0 AS relative_strength,
    'NEUTRAL' AS signal,
    COALESCE(pc_a.event_time, NOW()) AS last_updated
FROM trading_pairs tp
LEFT JOIN latest_prices pc_a ON pc_a.symbol = tp.symbol_a
LEFT JOIN latest_prices pc_b ON pc_b.symbol = tp.symbol_b
WHERE pc_a.price IS NOT NULL AND pc_b.price IS NOT NULL;
