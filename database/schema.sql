-- SQL Server Data Mart Schema
-- Star Schema Implementation (FR-12)
-- Database: TrafficAnalytics

-- Drop existing tables if they exist (for development)
IF OBJECT_ID('fact_traffic', 'U') IS NOT NULL DROP TABLE fact_traffic;
IF OBJECT_ID('dim_camera', 'U') IS NOT NULL DROP TABLE dim_camera;
IF OBJECT_ID('dim_time', 'U') IS NOT NULL DROP TABLE dim_time;

-- =====================================================
-- Dimension Table: dim_camera
-- Stores camera information and location details
-- =====================================================
CREATE TABLE dim_camera (
    camera_key INT IDENTITY(1,1) PRIMARY KEY,
    camera_id VARCHAR(50) NOT NULL UNIQUE,
    camera_name VARCHAR(100) NOT NULL,
    location VARCHAR(200) NOT NULL,
    latitude DECIMAL(10, 8),
    longitude DECIMAL(11, 8),
    direction VARCHAR(50),  -- e.g., 'North', 'South', 'East', 'West'
    road_type VARCHAR(50),  -- e.g., 'Main Road', 'Campus Road', 'Parking'
    installation_date DATE,
    status VARCHAR(20) DEFAULT 'Active',  -- Active, Inactive, Maintenance
    created_at DATETIME DEFAULT GETDATE(),
    updated_at DATETIME DEFAULT GETDATE()
);

-- Create index on camera_id for faster lookups
CREATE INDEX idx_camera_id ON dim_camera(camera_id);

-- =====================================================
-- Dimension Table: dim_time
-- Pre-populated time dimension for efficient queries
-- =====================================================
CREATE TABLE dim_time (
    time_key INT IDENTITY(1,1) PRIMARY KEY,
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
    is_weekend BIT NOT NULL,
    is_holiday BIT DEFAULT 0,
    time_of_day VARCHAR(20),  -- Morning, Afternoon, Evening, Night
    created_at DATETIME DEFAULT GETDATE()
);

-- Create unique index on date_value and hour
CREATE UNIQUE INDEX idx_time_date_hour ON dim_time(date_value, hour);

-- =====================================================
-- Fact Table: fact_traffic
-- Core fact table storing vehicle counts
-- =====================================================
CREATE TABLE fact_traffic (
    traffic_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    camera_key INT NOT NULL,
    timestamp DATETIME NOT NULL,
    car_count INT NOT NULL DEFAULT 0,
    motorcycle_count INT NOT NULL DEFAULT 0,
    total_count AS (car_count + motorcycle_count) PERSISTED,
    created_at DATETIME DEFAULT GETDATE(),
    
    -- Foreign key constraints
    CONSTRAINT fk_camera FOREIGN KEY (camera_key) 
        REFERENCES dim_camera(camera_key),
    
    -- Ensure non-negative counts
    CONSTRAINT chk_car_count CHECK (car_count >= 0),
    CONSTRAINT chk_motorcycle_count CHECK (motorcycle_count >= 0)
);

-- Create indexes for efficient queries (FR-13)
CREATE INDEX idx_traffic_timestamp ON fact_traffic(timestamp);
CREATE INDEX idx_traffic_camera ON fact_traffic(camera_key);
CREATE INDEX idx_traffic_camera_timestamp ON fact_traffic(camera_key, timestamp);

-- =====================================================
-- Stored Procedure: Insert Camera Dimension
-- =====================================================
CREATE PROCEDURE sp_insert_camera
    @camera_id VARCHAR(50),
    @camera_name VARCHAR(100),
    @location VARCHAR(200),
    @latitude DECIMAL(10, 8) = NULL,
    @longitude DECIMAL(11, 8) = NULL,
    @direction VARCHAR(50) = NULL,
    @road_type VARCHAR(50) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    
    IF NOT EXISTS (SELECT 1 FROM dim_camera WHERE camera_id = @camera_id)
    BEGIN
        INSERT INTO dim_camera (
            camera_id, camera_name, location, latitude, longitude, 
            direction, road_type, installation_date
        )
        VALUES (
            @camera_id, @camera_name, @location, @latitude, @longitude,
            @direction, @road_type, GETDATE()
        );
        
        SELECT 'Camera inserted successfully' AS Result;
    END
    ELSE
    BEGIN
        SELECT 'Camera already exists' AS Result;
    END
END;
GO

-- =====================================================
-- Stored Procedure: Populate Time Dimension
-- Populates dim_time for a given date range
-- =====================================================
CREATE PROCEDURE sp_populate_time_dimension
    @start_date DATE,
    @end_date DATE
AS
BEGIN
    SET NOCOUNT ON;
    
    DECLARE @current_date DATE = @start_date;
    DECLARE @hour INT;
    
    WHILE @current_date <= @end_date
    BEGIN
        SET @hour = 0;
        
        WHILE @hour < 24
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM dim_time 
                WHERE date_value = @current_date AND hour = @hour
            )
            BEGIN
                INSERT INTO dim_time (
                    date_value, year, quarter, month, month_name,
                    week_of_year, day_of_month, day_of_week, day_name,
                    hour, is_weekend, time_of_day
                )
                VALUES (
                    @current_date,
                    YEAR(@current_date),
                    DATEPART(QUARTER, @current_date),
                    MONTH(@current_date),
                    DATENAME(MONTH, @current_date),
                    DATEPART(WEEK, @current_date),
                    DAY(@current_date),
                    DATEPART(WEEKDAY, @current_date),
                    DATENAME(WEEKDAY, @current_date),
                    @hour,
                    CASE WHEN DATEPART(WEEKDAY, @current_date) IN (1, 7) 
                         THEN 1 ELSE 0 END,
                    CASE 
                        WHEN @hour BETWEEN 6 AND 11 THEN 'Morning'
                        WHEN @hour BETWEEN 12 AND 17 THEN 'Afternoon'
                        WHEN @hour BETWEEN 18 AND 21 THEN 'Evening'
                        ELSE 'Night'
                    END
                );
            END
            
            SET @hour = @hour + 1;
        END
        
        SET @current_date = DATEADD(DAY, 1, @current_date);
    END
    
    SELECT 'Time dimension populated successfully' AS Result;
END;
GO

-- =====================================================
-- View: Hourly Traffic Summary
-- Aggregates traffic counts by hour for analytics
-- =====================================================
CREATE VIEW v_hourly_traffic_summary AS
SELECT 
    c.camera_id,
    c.camera_name,
    c.location,
    CAST(f.timestamp AS DATE) AS date_value,
    DATEPART(HOUR, f.timestamp) AS hour,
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
    CAST(f.timestamp AS DATE), DATEPART(HOUR, f.timestamp);
GO

-- =====================================================
-- View: Daily Traffic Summary
-- =====================================================
CREATE VIEW v_daily_traffic_summary AS
SELECT 
    c.camera_id,
    c.camera_name,
    c.location,
    CAST(f.timestamp AS DATE) AS date_value,
    SUM(f.car_count) AS total_cars,
    SUM(f.motorcycle_count) AS total_motorcycles,
    SUM(f.total_count) AS total_vehicles,
    AVG(f.car_count) AS avg_cars,
    AVG(f.motorcycle_count) AS avg_motorcycles
FROM fact_traffic f
JOIN dim_camera c ON f.camera_key = c.camera_key
GROUP BY 
    c.camera_id, c.camera_name, c.location,
    CAST(f.timestamp AS DATE);
GO

-- =====================================================
-- Sample Data Insertion
-- =====================================================

-- Insert sample cameras
EXEC sp_insert_camera 
    @camera_id = 'CCTV-GATE-01',
    @camera_name = 'Main Gate Camera 1',
    @location = 'Main Gate - Entry',
    @latitude = -5.3583,
    @longitude = 105.3144,
    @direction = 'Inbound',
    @road_type = 'Main Road';

EXEC sp_insert_camera 
    @camera_id = 'CCTV-GATE-02',
    @camera_name = 'Main Gate Camera 2',
    @location = 'Main Gate - Exit',
    @latitude = -5.3584,
    @longitude = 105.3145,
    @direction = 'Outbound',
    @road_type = 'Main Road';

EXEC sp_insert_camera 
    @camera_id = 'CCTV-PARKING-01',
    @camera_name = 'Parking Area Camera 1',
    @location = 'Student Parking Area',
    @latitude = -5.3590,
    @longitude = 105.3150,
    @direction = 'Overview',
    @road_type = 'Parking';

-- Populate time dimension for 2025
EXEC sp_populate_time_dimension 
    @start_date = '2025-01-01',
    @end_date = '2025-12-31';

-- =====================================================
-- Maintenance: Archive old data (optional)
-- =====================================================
CREATE PROCEDURE sp_archive_old_traffic_data
    @days_to_keep INT = 90
AS
BEGIN
    SET NOCOUNT ON;
    
    DECLARE @cutoff_date DATETIME = DATEADD(DAY, -@days_to_keep, GETDATE());
    
    DELETE FROM fact_traffic
    WHERE timestamp < @cutoff_date;
    
    SELECT @@ROWCOUNT AS rows_deleted, @cutoff_date AS cutoff_date;
END;
GO

PRINT 'Database schema created successfully!';
PRINT 'Next steps:';
PRINT '1. Review and customize camera data';
PRINT '2. Configure Kafka consumer to start writing data';
PRINT '3. Setup Grafana dashboards';
