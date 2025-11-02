# Real-Time Traffic Flow Analysis System - AI Agent Guide

## Architecture: Kappa + Lightweight Laptop Deployment

**Critical Context**: Streaming data pipeline with Kappa architecture (single processing layer) optimized for laptop deployment (~5.5GB RAM). Processes RTSP video streams through: Ingestion → Kafka → Spark+YOLOv8 → PostgreSQL → Grafana.

### Data Flow & Service Boundaries
```
RTSP Cameras → [rtsp_ingestion.py] → Kafka(traffic.frames.raw)
→ [spark_streaming_job.py + YOLOv8 + ByteTrack] → Kafka(traffic-output)
→ [kafka_to_postgres.py] → PostgreSQL(star schema) → Grafana
```

**Key Design Decisions**:
- **camera_id as Kafka partition key** ensures ordered frame processing per camera
- **PostgreSQL replaces SQL Server** for lightweight deployment (saves ~1.8GB RAM)
- **Base64 JPEG encoding** in Kafka for cross-platform compatibility
- **StatefulTracker singleton** maintains ByteTrack state across frames (critical for Kappa architecture)
- **approx_count_distinct** prevents ID-switching inflation in vehicle counts

## Developer Workflows

### Quick Start (Primary Method)
```bash
./scripts/quick_start.sh  # Auto-installs UV, deps, downloads YOLOv8, starts Docker
```
**Never use pip directly** - this project uses [UV package manager](https://github.com/astral-sh/uv) (10-100x faster). UV auto-installed by quick_start.sh.

**GPU Support**: Auto-detects NVIDIA GPUs. For older GPUs (GeForce 940M, CUDA 11.8):
```bash
uv pip install torch==2.1.0+cu118 torchvision==0.16.0+cu118 --extra-index-url https://download.pytorch.org/whl/cu118
```

### Manual Testing Workflow
```bash
# 1. Start services
docker compose up -d

# 2. Run Spark streaming job (ALWAYS use uv run, not direct python)
nohup uv run python -m src.processing.spark_streaming_job \
  --kafka-servers localhost:9093 \
  --input-topic traffic.frames.raw \
  --output-topic traffic-output \
  --model-path models/yolov8n.pt \
  > /tmp/spark_job.log 2>&1 &

# 3. Run ingestion manager
uv run python -m src.ingestion.ingestion_manager --config config/cameras.yaml

# 4. Monitor pipeline health
tail -f /tmp/spark_job.log | grep -E "(Stage|Detection|ERROR)"

# 5. Verify detections via Kafka consumer
uv run python -c "
from kafka import KafkaConsumer
import json
consumer = KafkaConsumer('traffic-output', bootstrap_servers='localhost:9093',
                         auto_offset_reset='latest',
                         value_deserializer=lambda x: json.loads(x.decode('utf-8')))
for msg in consumer:
    print(f\"Cars: {msg.value['car_count']}, Motorcycles: {msg.value['motorcycle_count']}\")
    break
"

# 6. Run tests
pytest tests/
```

## Project-Specific Patterns

### 1. StatefulTracker Singleton (CRITICAL)
**Kappa Architecture Fix**: ByteTrack requires persistent state across frames. Use singleton pattern:

```python
class StatefulTracker:
    _instance = None

    def __new__(cls, model_path: str = "yolov8n.pt"):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance
```

**Camera-specific ID offsets** prevent collisions:
```python
def get_camera_offset(self, camera_id: str) -> int:
    if camera_id not in self.camera_offsets:
        self.camera_offsets[camera_id] = self.next_offset
        self.next_offset += 10000  # Space out offsets
    return self.camera_offsets[camera_id]
```

### 2. Vehicle Counting: approx_count_distinct Only
**NEVER use `count("track_id")`** - counts every frame appearance!

```python
# ❌ WRONG - inflates counts (car in 100 frames = 100 cars)
.agg(count("track_id").alias("count"))

# ✅ CORRECT - counts unique vehicles
.agg(approx_count_distinct("track_id").alias("count"))
```

### 3. Frame Processing Pipeline
**Sequential processing per camera** (critical for ByteTrack):
```python
# Group by camera, sort by frame_number, then process sequentially
df.groupBy("camera_id") \
  .applyInPandas(process_camera_frames, schema)
```

**Base64 JPEG encoding/decoding**:
```python
# Encode: rtsp_ingestion.py
result, encoded = cv2.imencode('.jpg', frame, [cv2.IMWRITE_JPEG_QUALITY, 80])
frame_base64 = base64.b64encode(encoded).decode('utf-8')

# Decode: spark_streaming_job.py
frame_bytes = base64.b64decode(frame_data)
frame = cv2.imdecode(np.frombuffer(frame_bytes, np.uint8), cv2.IMREAD_COLOR)
```

### 4. Spark Streaming: Conditional Aggregation (No Pivot)
**NEVER use `pivot()` in streaming** - it's not supported! Use conditional aggregation:

```python
# ❌ WRONG - pivot not supported in streaming
.pivot("vehicle_class").sum("count")

# ✅ CORRECT - use conditional aggregation
.agg(
    sum(when(col("vehicle_class") == "car", col("count")).otherwise(0)).alias("car_count"),
    sum(when(col("vehicle_class") == "motorcycle", col("count")).otherwise(0)).alias("motorcycle_count")
)
```

**Output mode for aggregations**: Use `outputMode("update")` for windowed aggregations, not `outputMode("append")`
**Always join via keys** (not raw IDs):
```sql
-- Use camera_key, not camera_id
SELECT f.car_count, c.location
FROM fact_traffic f
JOIN dim_camera c ON f.camera_key = c.camera_key
```

**Upsert pattern** for camera inserts:
```python
# Use upsert_camera() function, not direct INSERT
```

### 5. Error Handling: Auto-Reconnect Pattern
All network components use exponential backoff:
```python
while self.running:
    if not self.cap or not self.cap.isOpened():
        self.connect_stream()  # Auto-reconnect on failure
        time.sleep(self.reconnect_delay)
```

## Integration Points

### Kafka Topics & Message Formats
- **Input**: `traffic.frames.raw` (partitioned by camera_id)
  ```json
  {"camera_id": "CCTV-GATE-01", "timestamp": "2025-10-31T...",
   "frame_data": "<base64_jpeg>", "frame_number": 123}
  ```
- **Output**: `traffic-output`
  ```json
  {"camera_id": "CCTV-GATE-01", "car_count": 5, "motorcycle_count": 2}
  ```

### External Dependencies
- **YOLOv8 model**: Auto-downloaded to `models/yolov8n.pt`
- **RTSP cameras**: Configured in `config/cameras.yaml`
- **Grafana dashboards**: JSON in `grafana/dashboards/`

## Critical Files to Understand

- **Data flow entry**: `src/ingestion/rtsp_ingestion.py:L187-250`
- **Detection logic**: `src/processing/spark_streaming_job.py:L50-105`
- **StatefulTracker**: `src/processing/spark_streaming_job.py:L25-80`
- **Database schema**: `database/postgres_schema.sql`
- **Container config**: `docker-compose.yml` (memory limits critical)

## Testing Conventions

- **Unit tests**: Mock Kafka, OpenCV, YOLOv8
- **Integration tests**: Use `docker compose`
- **Always test with**: `pytest tests/` (not `uv run python -m unittest`)

## Common Pitfalls

1. **RAM limits**: Don't exceed 8GB - adjust `docker-compose.yml` memory limits
2. **PostgreSQL syntax**: Use `psycopg2` syntax (`%s` placeholders, `LIMIT` not `TOP`)
3. **Spark checkpointing**: Must be persistent (`/tmp/spark-checkpoint` mounted)
4. **Camera partition key**: Changing breaks ordered processing - keep `camera_id`
5. **Vehicle counting**: Always `approx_count_distinct("track_id")`, never `count("track_id")`
6. **ByteTrack config**: References non-existent file - uses default settings
7. **PyArrow disabled**: Don't enable Arrow (`spark.sql.execution.arrow.pyspark.enabled=false`)
8. **Fine-tuned models**: Verify class IDs match (0=car, 1=motorcycle for yolov8n.pt)
9. **Confidence threshold**: Default 0.25 may miss vehicles - lower to 0.20
10. **Kafka ports**: Use 9093 for host connections, not 9092 (Docker internal)
11. **Spark warnings**: `HDFSBackedStateStoreProvider`, `ResolveWriteToStream` are normal
