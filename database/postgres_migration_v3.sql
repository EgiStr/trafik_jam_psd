-- PostgreSQL Schema Migration: Add line_crossed_count support (Edge Architecture v3.0)
-- Migration to support line crossing counting logic

-- =====================================================
-- Migration 1: Add line_crossed_count column to fact_traffic
-- =====================================================

-- Add new column for line crossing count
ALTER TABLE fact_traffic 
ADD COLUMN IF NOT EXISTS line_crossed_count INT NOT NULL DEFAULT 0 
CHECK (line_crossed_count >= 0);

-- Update total_count to include line_crossed_count if needed
-- Note: We keep car_count and motorcycle_count for backward compatibility
-- line_crossed_count represents vehicles that actually crossed the virtual line

-- =====================================================
-- Migration 2: Update unique constraint for window-based counting
-- =====================================================

-- Drop old unique constraint if exists
ALTER TABLE fact_traffic 
DROP CONSTRAINT IF EXISTS fact_traffic_camera_timestamp_unique;

-- Create new unique index for window-based upserts
-- This allows multiple writes per second but prevents duplicate windows
CREATE UNIQUE INDEX IF NOT EXISTS fact_traffic_camera_window_unique 
ON fact_traffic (camera_key, DATE_TRUNC('second', timestamp));

-- =====================================================
-- Migration 3: Add comment for documentation
-- =====================================================

COMMENT ON COLUMN fact_traffic.line_crossed_count IS 'Count of vehicles that crossed the virtual line in the frame (Edge v3.0)';
COMMENT ON TABLE fact_traffic IS 'Traffic count facts from edge detection (v3.0: YOLO+ByteTrack+Line Crossing)';

-- =====================================================
-- Migration 4: Create materialized view for line crossing analytics
-- =====================================================

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_line_crossing_hourly AS
SELECT 
    c.camera_id,
    c.camera_name,
    c.location,
    DATE_TRUNC('hour', f.timestamp) as hour,
    SUM(f.line_crossed_count) as total_crossed,
    SUM(f.car_count) as total_cars_detected,
    SUM(f.motorcycle_count) as total_motorcycles_detected,
    COUNT(*) as sample_count,
    AVG(f.line_crossed_count) as avg_crossed_per_window
FROM fact_traffic f
JOIN dim_camera c ON f.camera_key = c.camera_key
GROUP BY c.camera_id, c.camera_name, c.location, DATE_TRUNC('hour', f.timestamp);

-- Create index on materialized view
CREATE INDEX IF NOT EXISTS idx_mv_line_crossing_hour 
ON mv_line_crossing_hourly(hour);

CREATE INDEX IF NOT EXISTS idx_mv_line_crossing_camera 
ON mv_line_crossing_hourly(camera_id);

-- =====================================================
-- Migration 5: Create function to refresh materialized view
-- =====================================================

CREATE OR REPLACE FUNCTION refresh_line_crossing_hourly()
RETURNS void AS $$
BEGIN
    REFRESH MATERIALIZED VIEW CONCURRENTLY mv_line_crossing_hourly;
END;
$$ LANGUAGE plpgsql;

-- =====================================================
-- Migration 6: Verify migration
-- =====================================================

DO $$
BEGIN
    -- Verify column exists
    IF EXISTS (
        SELECT 1 
        FROM information_schema.columns 
        WHERE table_name='fact_traffic' AND column_name='line_crossed_count'
    ) THEN
        RAISE NOTICE 'Migration successful: line_crossed_count column added';
    ELSE
        RAISE EXCEPTION 'Migration failed: line_crossed_count column not found';
    END IF;
    
    -- Verify unique index exists
    IF EXISTS (
        SELECT 1 
        FROM pg_indexes 
        WHERE tablename='fact_traffic' AND indexname='fact_traffic_camera_window_unique'
    ) THEN
        RAISE NOTICE 'Migration successful: unique index created';
    ELSE
        RAISE EXCEPTION 'Migration failed: unique index not found';
    END IF;
END $$;

-- =====================================================
-- Example Usage
-- =====================================================

-- Insert with line crossing count (upsert logic)
/*
INSERT INTO fact_traffic (camera_key, timestamp, car_count, motorcycle_count, line_crossed_count)
VALUES (1, NOW(), 5, 3, 8)
ON CONFLICT (camera_key, DATE_TRUNC('second', timestamp))
DO UPDATE SET
    car_count = fact_traffic.car_count + EXCLUDED.car_count,
    motorcycle_count = fact_traffic.motorcycle_count + EXCLUDED.motorcycle_count,
    line_crossed_count = fact_traffic.line_crossed_count + EXCLUDED.line_crossed_count;
*/

-- Query line crossing analytics
/*
SELECT 
    camera_id,
    hour,
    total_crossed,
    total_cars_detected,
    total_motorcycles_detected,
    ROUND(avg_crossed_per_window, 2) as avg_per_window
FROM mv_line_crossing_hourly
WHERE hour > NOW() - INTERVAL '24 hours'
ORDER BY hour DESC, camera_id;
*/

-- =====================================================
-- Rollback Plan (if needed)
-- =====================================================

/*
-- Rollback Migration 4-5 (materialized view)
DROP MATERIALIZED VIEW IF EXISTS mv_line_crossing_hourly CASCADE;
DROP FUNCTION IF EXISTS refresh_line_crossing_hourly();

-- Rollback Migration 2 (unique index)
DROP INDEX IF EXISTS fact_traffic_camera_window_unique;
CREATE UNIQUE INDEX fact_traffic_camera_timestamp_unique 
ON fact_traffic (camera_key, timestamp);

-- Rollback Migration 1 (column)
ALTER TABLE fact_traffic DROP COLUMN IF EXISTS line_crossed_count;
*/
