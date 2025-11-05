
-- PostgreSQL Schema for Traffic Analytics
-- Lightweight version for laptop deployment
-- Database: traffic_analytics

-- Drop existing tables if they exist
DROP TABLE IF EXISTS fact_traffic CASCADE;
DROP TABLE IF EXISTS dim_camera CASCADE;
DROP TABLE IF EXISTS dim_time CASCADE;

-- =====================================================
-- Dimension Table: dim_camera
-- =====================================================
CREATE TABLE dim_camera (
    camera_key SERIAL PRIMARY KEY,
    camera_id VARCHAR(50) NOT NULL UNIQUE,
    camera_name VARCHAR(100) NOT NULL,
    location VARCHAR(200) NOT NULL,
    latitude DECIMAL(10, 8),
    longitude DECIMAL(11, 8),
    direction VARCHAR(50),
    road_type VARCHAR(50),
    installation_date DATE DEFAULT CURRENT_DATE,
    status VARCHAR(20) DEFAULT 'Active',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create index
CREATE INDEX idx_camera_id ON dim_camera(camera_id);

-- =====================================================
-- Dimension Table: dim_time
-- =====================================================
CREATE TABLE dim_time (
    time_key SERIAL PRIMARY KEY,
    date_value DATE NOT NULL,
    year INT NOT NULL,
    quarter INT NOT NULL,
    month INT NOT NULL,
    month_name VARCHAR(20) NOT NULL,
    week_of_year INT NOT NULL,
    day_of_month INT NOT NULL,
    day_of_week INT NOT NULL,
    day_name VARCHAR(20) NOT NULL,
    hour INT NOT NULL,
    is_weekend BOOLEAN NOT NULL,
    is_holiday BOOLEAN DEFAULT FALSE,
    time_of_day VARCHAR(20),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(date_value, hour)
);

-- =====================================================
-- Fact Table: fact_traffic
-- =====================================================
CREATE TABLE fact_traffic (
    traffic_id BIGSERIAL PRIMARY KEY,
    camera_key INT NOT NULL REFERENCES dim_camera(camera_key),
    timestamp TIMESTAMP NOT NULL,
    car_count INT NOT NULL DEFAULT 0 CHECK (car_count >= 0),
    motorcycle_count INT NOT NULL DEFAULT 0 CHECK (motorcycle_count >= 0),
    total_count INT GENERATED ALWAYS AS (car_count + motorcycle_count) STORED,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create indexes for efficient queries
CREATE INDEX idx_traffic_timestamp ON fact_traffic(timestamp);
CREATE INDEX idx_traffic_camera ON fact_traffic(camera_key);
CREATE INDEX idx_traffic_camera_timestamp ON fact_traffic(camera_key, timestamp);

-- =====================================================
-- Function: Insert or update camera
-- =====================================================
CREATE OR REPLACE FUNCTION upsert_camera(
    p_camera_id VARCHAR(50),
    p_camera_name VARCHAR(100),
    p_location VARCHAR(200),
    p_latitude DECIMAL(10, 8) DEFAULT NULL,
    p_longitude DECIMAL(11, 8) DEFAULT NULL,
    p_direction VARCHAR(50) DEFAULT NULL,
    p_road_type VARCHAR(50) DEFAULT NULL
) RETURNS INT AS $$
DECLARE
    v_camera_key INT;
BEGIN
    INSERT INTO dim_camera (
        camera_id, camera_name, location, latitude, longitude, 
        direction, road_type, installation_date
    )
    VALUES (
        p_camera_id, p_camera_name, p_location, p_latitude, p_longitude,
        p_direction, p_road_type, CURRENT_DATE
    )
    ON CONFLICT (camera_id) 
    DO UPDATE SET
        camera_name = EXCLUDED.camera_name,
        location = EXCLUDED.location,
        updated_at = CURRENT_TIMESTAMP
    RETURNING camera_key INTO v_camera_key;
    
    RETURN v_camera_key;
END;
$$ LANGUAGE plpgsql;

-- =====================================================
-- Function: Populate time dimension
-- =====================================================
CREATE OR REPLACE FUNCTION populate_time_dimension(
    start_date DATE,
    end_date DATE
) RETURNS TEXT AS $$
DECLARE
    current_date DATE := start_date;
    current_hour INT;
BEGIN
    WHILE current_date <= end_date LOOP
        current_hour := 0;
        
        WHILE current_hour < 24 LOOP
            INSERT INTO dim_time (
                date_value, year, quarter, month, month_name,
                week_of_year, day_of_month, day_of_week, day_name,
                hour, is_weekend, time_of_day
            )
            VALUES (
                current_date,
                EXTRACT(YEAR FROM current_date),
                EXTRACT(QUARTER FROM current_date),
                EXTRACT(MONTH FROM current_date),
                TO_CHAR(current_date, 'Month'),
                EXTRACT(WEEK FROM current_date),
                EXTRACT(DAY FROM current_date),
                EXTRACT(DOW FROM current_date),
                TO_CHAR(current_date, 'Day'),
                current_hour,
                EXTRACT(DOW FROM current_date) IN (0, 6),
                CASE 
                    WHEN current_hour BETWEEN 6 AND 11 THEN 'Morning'
                    WHEN current_hour BETWEEN 12 AND 17 THEN 'Afternoon'
                    WHEN current_hour BETWEEN 18 AND 21 THEN 'Evening'
                    ELSE 'Night'
                END
            )
            ON CONFLICT (date_value, hour) DO NOTHING;
            
            current_hour := current_hour + 1;
        END LOOP;
        
        current_date := current_date + INTERVAL '1 day';
    END LOOP;
    
    RETURN 'Time dimension populated successfully';
END;
$$ LANGUAGE plpgsql;

-- =====================================================
-- View: Hourly Traffic Summary
-- =====================================================
CREATE OR REPLACE VIEW v_hourly_traffic_summary AS
SELECT 
    c.camera_id,
    c.camera_name,
    c.location,
    DATE(f.timestamp) AS date_value,
    EXTRACT(HOUR FROM f.timestamp) AS hour,
    SUM(f.car_count) AS total_cars,
    SUM(f.motorcycle_count) AS total_motorcycles,
    SUM(f.total_count) AS total_vehicles,
    AVG(f.car_count) AS avg_cars,
    AVG(f.motorcycle_count) AS avg_motorcycles,
    COUNT(*) AS record_count
FROM fact_traffic f
JOIN dim_camera c ON f.camera_key = c.camera_key
GROUP BY 
    c.camera_id, c.camera_name, c.location,
    DATE(f.timestamp), EXTRACT(HOUR FROM f.timestamp);

-- =====================================================
-- View: Daily Traffic Summary
-- =====================================================
CREATE OR REPLACE VIEW v_daily_traffic_summary AS
SELECT 
    c.camera_id,
    c.camera_name,
    c.location,
    DATE(f.timestamp) AS date_value,
    SUM(f.car_count) AS total_cars,
    SUM(f.motorcycle_count) AS total_motorcycles,
    SUM(f.total_count) AS total_vehicles,
    AVG(f.car_count) AS avg_cars,
    AVG(f.motorcycle_count) AS avg_motorcycles
FROM fact_traffic f
JOIN dim_camera c ON f.camera_key = c.camera_key
GROUP BY 
    c.camera_id, c.camera_name, c.location,
    DATE(f.timestamp);

-- =====================================================
-- Function: Archive old data
-- =====================================================
CREATE OR REPLACE FUNCTION archive_old_traffic_data(
    days_to_keep INT DEFAULT 90
) RETURNS TEXT AS $$
DECLARE
    cutoff_date TIMESTAMP;
    rows_deleted INT;
BEGIN
    cutoff_date := CURRENT_TIMESTAMP - (days_to_keep || ' days')::INTERVAL;
    
    DELETE FROM fact_traffic
    WHERE timestamp < cutoff_date;
    
    GET DIAGNOSTICS rows_deleted = ROW_COUNT;
    
    RETURN 'Deleted ' || rows_deleted || ' rows older than ' || cutoff_date;
END;
$$ LANGUAGE plpgsql;

-- =====================================================
-- Insert sample cameras
-- =====================================================
SELECT upsert_camera(
    'CCTV-GATE-01',
    'Main Gate Camera 1',
    'Main Gate - Entry',
    -5.3583,
    105.3144,
    'Inbound',
    'Main Road'
);

SELECT upsert_camera(
    'CCTV-GATE-02',
    'Main Gate Camera 2',
    'Main Gate - Exit',
    -5.3584,
    105.3145,
    'Outbound',
    'Main Road'
);

SELECT upsert_camera(
    'CCTV-PARKING-01',
    'Parking Area Camera 1',
    'Student Parking Area',
    -5.3590,
    105.3150,
    'Overview',
    'Parking'
);

-- =====================================================
-- Populate time dimension for 2025
-- =====================================================
SELECT populate_time_dimension('2025-01-01'::DATE, '2025-12-31'::DATE);

-- =====================================================
-- Grant permissions (if needed)
-- =====================================================
-- GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO traffic_user;
-- GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO traffic_user;

-- Print success message
DO $$ 
BEGIN 
    RAISE NOTICE 'PostgreSQL schema created successfully!';
    RAISE NOTICE 'Database optimized for laptop deployment';
    RAISE NOTICE 'Next steps:';
    RAISE NOTICE '1. Update Python connector to use PostgreSQL (psycopg2)';
    RAISE NOTICE '2. Configure Grafana datasource for PostgreSQL';
    RAISE NOTICE '3. Start ingestion and processing services';
END $$;
