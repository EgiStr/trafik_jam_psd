# API Documentation

## Ingestion Service API

### RTSPIngestion Class

Main class for handling RTSP stream ingestion and Kafka publishing.

#### Constructor

```python
RTSPIngestion(
    camera_id: str,
    rtsp_url: str,
    kafka_bootstrap_servers: str,
    kafka_topic: str = "traffic.frames.raw",
    target_fps: int = 15,
    jpeg_quality: int = 80,
    reconnect_delay: int = 5
)
```

**Parameters:**
- `camera_id`: Unique identifier for the camera
- `rtsp_url`: RTSP stream URL (format: `rtsp://username:password@host:port/path`)
- `kafka_bootstrap_servers`: Comma-separated Kafka broker addresses
- `kafka_topic`: Kafka topic for publishing frames (default: "traffic.frames.raw")
- `target_fps`: Target frames per second to process (default: 15)
- `jpeg_quality`: JPEG compression quality 0-100 (default: 80)
- `reconnect_delay`: Delay in seconds before reconnecting on failure (default: 5)

#### Methods

**`connect_stream() -> bool`**

Connects to RTSP stream with error handling.

Returns: `True` if connection successful, `False` otherwise

**`run()`**

Main ingestion loop with auto-reconnect capability. Runs indefinitely until stopped.

**Example Usage:**

```python
from rtsp_ingestion import RTSPIngestion

ingestion = RTSPIngestion(
    camera_id="CCTV-01",
    rtsp_url="rtsp://admin:pass@192.168.1.100:554/stream1",
    kafka_bootstrap_servers="localhost:9092",
    target_fps=15
)

ingestion.run()
```

## Spark Streaming API

### Vehicle Detection Function

```python
count_vehicles(
    spark: SparkSession,
    kafka_servers: str,
    input_topic: str,
    output_topic: str,
    model_path: str,
    window_duration: str = "10 seconds"
)
```

**Parameters:**
- `spark`: Initialized SparkSession
- `kafka_servers`: Kafka bootstrap servers
- `input_topic`: Input Kafka topic (frames)
- `output_topic`: Output Kafka topic (counts)
- `model_path`: Path to YOLOv8 model file
- `window_duration`: Aggregation window (default: "10 seconds")

**Returns:** StreamingQuery object

**Example:**

```python
from pyspark.sql import SparkSession
from spark_streaming_job import count_vehicles, create_spark_session

spark = create_spark_session()

query = count_vehicles(
    spark=spark,
    kafka_servers="kafka:9092",
    input_topic="traffic.frames.raw",
    output_topic="traffic.counts",
    model_path="/app/models/yolov8n.pt"
)

query.awaitTermination()
```

## SQL Server Sink API

### SQLServerSink Class

Consumes vehicle counts from Kafka and stores in SQL Server.

#### Constructor

```python
SQLServerSink(
    kafka_bootstrap_servers: str,
    kafka_topic: str,
    sql_server: str,
    sql_database: str,
    sql_user: str,
    sql_password: str,
    consumer_group: str = "sqlserver-sink"
)
```

**Example:**

```python
from kafka_to_sqlserver import SQLServerSink

sink = SQLServerSink(
    kafka_bootstrap_servers="localhost:9092",
    kafka_topic="traffic.counts",
    sql_server="localhost",
    sql_database="TrafficAnalytics",
    sql_user="sa",
    sql_password="password"
)

sink.run()
```

## Data Formats

### Kafka Message Format

**Topic: `traffic.frames.raw`**

```json
{
  "camera_id": "CCTV-GATE-01",
  "timestamp": "2025-10-31T10:30:45.123456",
  "frame_data": "base64_encoded_jpeg_string",
  "frame_number": 12345
}
```

**Topic: `traffic.counts`**

```json
{
  "camera_id": "CCTV-GATE-01",
  "timestamp": "2025-10-31T10:30:50",
  "car_count": 15,
  "motorcycle_count": 23
}
```

## SQL Server Stored Procedures

### sp_insert_camera

Insert new camera into dimension table.

```sql
EXEC sp_insert_camera 
    @camera_id = 'CCTV-01',
    @camera_name = 'Main Gate Camera',
    @location = 'Main Gate',
    @latitude = -5.3583,
    @longitude = 105.3144,
    @direction = 'Inbound',
    @road_type = 'Main Road';
```

### sp_populate_time_dimension

Populate time dimension for date range.

```sql
EXEC sp_populate_time_dimension 
    @start_date = '2025-01-01',
    @end_date = '2025-12-31';
```

### sp_archive_old_traffic_data

Archive traffic data older than specified days.

```sql
EXEC sp_archive_old_traffic_data 
    @days_to_keep = 90;
```

## Views

### v_hourly_traffic_summary

Aggregated traffic by hour.

```sql
SELECT * FROM v_hourly_traffic_summary
WHERE camera_id = 'CCTV-01'
AND date_value = '2025-10-31'
ORDER BY hour;
```

### v_daily_traffic_summary

Aggregated traffic by day.

```sql
SELECT * FROM v_daily_traffic_summary
WHERE camera_id = 'CCTV-01'
AND date_value >= DATEADD(DAY, -7, GETDATE())
ORDER BY date_value DESC;
```

## Grafana Dashboard Queries

### Real-time Vehicle Count

```sql
SELECT TOP 1 
    SUM(car_count + motorcycle_count) as total_vehicles
FROM fact_traffic
ORDER BY timestamp DESC
```

### Hourly Trend (Last 24 Hours)

```sql
SELECT 
    timestamp,
    SUM(car_count) as cars,
    SUM(motorcycle_count) as motorcycles
FROM fact_traffic
WHERE timestamp >= DATEADD(HOUR, -24, GETDATE())
GROUP BY timestamp
ORDER BY timestamp
```

### Peak Hours This Week

```sql
SELECT 
    DATENAME(WEEKDAY, timestamp) as day_of_week,
    DATEPART(HOUR, timestamp) as hour,
    AVG(car_count + motorcycle_count) as avg_vehicles
FROM fact_traffic
WHERE timestamp >= DATEADD(DAY, -7, GETDATE())
GROUP BY 
    DATENAME(WEEKDAY, timestamp),
    DATEPART(HOUR, timestamp)
ORDER BY avg_vehicles DESC
```
