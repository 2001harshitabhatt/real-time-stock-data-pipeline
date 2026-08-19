-- =============================================================================
-- DEDUPLICATION VERIFICATION SCRIPT
-- =============================================================================

SELECT 'Total Records' AS metric, COUNT(*) AS value 
FROM stock_price_events
UNION ALL
SELECT 'Unique Event IDs' AS metric, COUNT(DISTINCT event_id) AS value 
FROM stock_price_events
UNION ALL
SELECT 'Duplicate Event IDs' AS metric, 
       COUNT(*) - COUNT(DISTINCT event_id) AS value 
FROM stock_price_events
UNION ALL
SELECT 'Unique Symbols' AS metric, COUNT(DISTINCT symbol) AS value 
FROM stock_price_events
UNION ALL
SELECT 'NULL Event IDs' AS metric, COUNT(*) AS value 
FROM stock_price_events 
WHERE event_id IS NULL
UNION ALL
SELECT 'NULL Symbols' AS metric, COUNT(*) AS value 
FROM stock_price_events 
WHERE symbol IS NULL
UNION ALL
SELECT 'NULL Prices' AS metric, COUNT(*) AS value 
FROM stock_price_events 
WHERE price IS NULL
UNION ALL
SELECT 'Invalid Prices ($0 or >$10k)' AS metric, COUNT(*) AS value 
FROM stock_price_events 
WHERE price <= 0 OR price > 10000;

SELECT 
    CASE 
        WHEN (SELECT COUNT(*) - COUNT(DISTINCT event_id) FROM stock_price_events) = 0 
             AND (SELECT COUNT(*) FROM stock_price_events WHERE price <= 0 OR price > 10000) = 0
        THEN '✅ All records are unique and valid'
        ELSE '⚠️ Issues found'
    END AS deduplication_status;
