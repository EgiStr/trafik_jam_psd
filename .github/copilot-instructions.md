# Real-Time Traffic Flow Analysis System - AI Agent Guide

## Architecture: Edge Intelligence v3.0

**Critical Context**: Real-time traffic analysis with edge-first architecture optimized for laptop deployment (~5.5GB RAM). All ML inference happens at the edge (per-camera process).

### Data Flow
```
RTSP Cameras → [EdgeRTSPIngestion: YOLO + ByteTrack + Line Crossing]
             → Kafka(traffic.detections) → [Spark Aggregation]
             → PostgreSQL(star schema) → Grafana
```

### Key Design Decisions
- **Edge Intelligence**: YOLOv11 detection + ByteTrack tracking + line crossing all run per-camera at ingestion (no separate tracker service)
- **Metadata-only Kafka**: Publishes JSON detections, NOT video frames (bandwidth efficient)
- **Redis State**: Camera offsets + tracker state persist across restarts with circuit breaker pattern
- **Direct Spark Writes**: `foreachBatch` writes to PostgreSQL using `psycopg2.extras.execute_values`
- **Camera-specific ID offsets**: Prevent track ID collisions (10000 offset per camera)
- **Fine-tuned YOLOv11**: Class 0=car, Class 1=motorcycle only

## Developer Workflows

### Quick Start
```bash
./scripts/quick_start.sh  # Auto-installs UV, detects GPU, downloads model, starts Docker
```

**Use UV, never pip** - 10-100x faster. For older GPUs (CUDA 11.8):
```bash
uv pip install torch==2.1.0+cu118 torchvision==0.16.0+cu118 --extra-index-url https://download.pytorch.org/whl/cu118
```

### Running Services
```bash
# Terminal 1: Edge Ingestion (includes YOLO + tracking + line crossing)
uv run python -m src.ingestion.ingestion_manager --config config/cameras.yaml

# Terminal 2: Spark Aggregation
POSTGRES_HOST=localhost POSTGRES_PORT=5432 POSTGRES_DB=traffic_analytics \
POSTGRES_USER=traffic_user POSTGRES_PASSWORD=traffic_pass \
uv run python -m src.processing.aggregation_job --kafka-servers localhost:9093
```

### Monitoring
```bash
# Verify Kafka detections
uv run python -c "
from kafka import KafkaConsumer; import json
c = KafkaConsumer('traffic.detections', bootstrap_servers='localhost:9093', consumer_timeout_ms=5000)
for m in c: print(json.loads(m.value)); break"

# Check PostgreSQL
docker exec -it postgres psql -U traffic_user -d traffic_analytics -c "SELECT * FROM fact_traffic ORDER BY timestamp DESC LIMIT 5;"
```

## Critical Patterns

### 1. Vehicle Counting: approx_count_distinct ONLY
```python
# ❌ WRONG - counts every frame (car in 100 frames = 100 cars)
.agg(count("track_id").alias("count"))

# ✅ CORRECT - counts unique vehicles per window
.agg(approx_count_distinct("track_id").alias("count"))
```

### 2. Spark Streaming: Conditional Aggregation (No Pivot)
```python
# ❌ WRONG - pivot not supported in streaming
.pivot("vehicle_class").sum("count")

# ✅ CORRECT
.agg(
    spark_sum(when(col("vehicle_class") == "car", col("count")).otherwise(0)).alias("car_count"),
    spark_sum(when(col("vehicle_class") == "motorcycle", col("count")).otherwise(0)).alias("motorcycle_count")
)
```

### 3. Redis Circuit Breaker (see `edge_rtsp_ingestion.py`)
```python
def _is_redis_available(self) -> bool:
    if self.redis_circuit_open:
        if time.time() - self.redis_last_failure_time > self.redis_circuit_timeout:
            self.redis_circuit_open = False
            return True
        return False
    return True
```

### 4. Line Crossing Detection
Virtual line at configurable height (`line_position: 0.6` = 60% of frame). Vehicles counted when center crosses from above to below with hysteresis margin.

## Integration Points

### Kafka Topic: `traffic.detections`
```json
{"camera_id": "CCTV-GATE-01", "timestamp": "2025-11-02T...", "track_id": 10001, 
 "vehicle_class": "car", "confidence": 0.93, "line_crossed": true}
```

### PostgreSQL Star Schema
- **dim_camera**: `(camera_key, camera_id, location, ...)`
- **fact_traffic**: `(camera_key, timestamp, car_count, motorcycle_count)` with unique constraint on `(camera_key, timestamp)`

### Redis Keys
- `camera_offsets`: Pickled dict of camera_id → offset (prevents ID collisions)

## Critical Files
- **Edge ingestion**: `src/ingestion/edge_rtsp_ingestion.py` (YOLO + ByteTrack + line crossing)
- **Manager**: `src/ingestion/ingestion_manager.py` (multiprocess camera orchestration)
- **Aggregation**: `src/processing/aggregation_job.py` (Spark → PostgreSQL)
- **Schema**: `database/postgres_schema.sql`
- **Config**: `config/cameras.yaml`, `docker-compose.yml`

## Common Pitfalls
1. **Kafka port**: Use `9093` for host, not `9092` (Docker internal)
2. **Memory**: Stay under 8GB total - check `docker-compose.yml` limits
3. **YOLO classes**: Fine-tuned model: 0=car, 1=motorcycle (not COCO classes)
4. **Camera mappings**: Ensure cameras exist in `dim_camera` before aggregation
5. **PyArrow**: Keep disabled (`spark.sql.execution.arrow.pyspark.enabled=false`)
6. **Window duration**: Use 10-second windows for reasonable aggregation granularity

## Testing
```bash
pytest tests/  # Unit tests with mocked Kafka, OpenCV, Redis
```
