-- sql/0001_add_unique_event_id.sql
-- Add UNIQUE constraint on event_id for idempotent writes
-- This enables INSERT ... ON CONFLICT (event_id) DO NOTHING

-- Check if constraint exists before adding
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 
        FROM information_schema.table_constraints 
        WHERE constraint_name = 'unique_event_id' 
        AND table_name = 'stock_price_events'
    ) THEN
        ALTER TABLE stock_price_events 
        ADD CONSTRAINT unique_event_id UNIQUE (event_id);
        
        RAISE NOTICE '✅ Added UNIQUE constraint on event_id';
    ELSE
        RAISE NOTICE 'ℹ️ Constraint unique_event_id already exists';
    END IF;
END $$;

-- Verify the constraint
SELECT 
    constraint_name,
    constraint_type,
    table_name
FROM information_schema.table_constraints
WHERE table_name = 'stock_price_events'
AND constraint_type = 'UNIQUE';