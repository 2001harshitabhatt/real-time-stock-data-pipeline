-- sql/0002_create_dedup_index.sql
-- Create index for fast deduplication lookups
-- This significantly speeds up the ON CONFLICT check for INSERT operations

-- Index for fast event_id lookups (critical for deduplication)
CREATE INDEX IF NOT EXISTS idx_stock_price_events_event_id 
ON stock_price_events (event_id);

-- Composite index for common query patterns
CREATE INDEX IF NOT EXISTS idx_stock_price_events_symbol_time 
ON stock_price_events (symbol, event_time DESC);

-- Index for latest price queries (used by dashboard)
CREATE INDEX IF NOT EXISTS idx_stock_price_events_latest 
ON stock_price_events (symbol, event_time DESC);

-- Verify indexes
SELECT 
    indexname, 
    indexdef 
FROM pg_indexes 
WHERE tablename = 'stock_price_events' 
ORDER BY indexname;

-- Show index usage statistics
SELECT 
    schemaname,
    tablename,
    indexname,
    idx_scan,
    idx_tup_read,
    idx_tup_fetch
FROM pg_stat_user_indexes
WHERE tablename = 'stock_price_events';