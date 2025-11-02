# Real-Time Traffic Flow Analysis System - AI Agent Guide

## Architecture: Kappa + Lightweight Laptop Deployment

**Critical Context**: This is a **streaming data pipeline** with Kappa architecture (single processing layer) optimized for **laptop deployment (~5.5GB RAM)**. The system processes RTSP video streams through: Ingestion → Kafka → Spark+YOLOv8 → PostgreSQL → Grafana.

### Data Flow & Service Boundaries

```
RTSP Cameras → [rtsp_ingestion.py] → Kafka(traffic.frames.raw)
→ [spark_streaming_job.py + YOLOv8 + ByteTrack] → Kafka(traffic-output)
→ [kafka_to_postgres.py] → PostgreSQL(star schema) → Grafana
```

**Key Design Decisions**:
- **camera_id as Kafka partition key** (in `rtsp_ingestion.py:L159-163`) ensures ordered frame processing per camera
- **PostgreSQL replaces SQL Server** for lightweight deployment (see `LIGHTWEIGHT_VERSION.md`)
- **Base64 JPEG encoding** (not raw video) in Kafka for cross-platform compatibility
- **ByteTrack persistence** in YOLOv8 (`spark_streaming_job.py:L84`) maintains tracking across frames
- **approx_count_distinct** (not count) for vehicle counts (`spark_streaming_job.py:L271`) prevents ID-switching inflation

## Developer Workflows

### Quick Start (Primary Method)
```bash
./scripts/quick_start.sh  # Auto-installs UV, deps, downloads YOLOv8, starts Docker
```
**Never use pip directly** - this project uses [UV package manager](https://github.com/astral-sh/uv) (10-100x faster). UV is auto-installed by quick_start.sh.

**GPU Support**: The system auto-detects NVIDIA GPUs and installs CUDA-enabled PyTorch. Tested with GeForce 940M (Compute Capability 5.0, CUDA 11.8).

### Manual Installation with GPU
```bash
# Clean cache if disk space is low
uv cache clean

# Install with GPU support (CUDA 11.8 for older GPUs)
uv pip install -e ".[dev]"
uv pip install torch==2.1.0+cu118 torchvision==0.16.0+cu118 --extra-index-url https://download.pytorch.org/whl/cu118

# Verify GPU
uv run uv run python -c "import torch; print(f'GPU: {torch.cuda.get_device_name(0) if torch.cuda.is_available() else \"CPU only\"}')"
```

## Developer Workflows

### Quick Start (Primary Method)
```bash
./scripts/quick_start.sh  # Auto-installs UV, deps, downloads YOLOv8, starts Docker
```
**Never use pip directly** - this project uses [UV package manager](https://github.com/astral-sh/uv) (10-100x faster). UV is auto-installed by quick_start.sh.

**GPU Support**: The system auto-detects NVIDIA GPUs and installs CUDA-enabled PyTorch. Tested with GeForce 940M (Compute Capability 5.0, CUDA 11.8).

### Manual Installation with GPU
```bash
# Clean cache if disk space is low
uv cache clean

# Install with GPU support (CUDA 11.8 for older GPUs)
uv pip install -e ".[dev]"
uv pip install torch==2.1.0+cu118 torchvision==0.16.0+cu118 --extra-index-url https://download.pytorch.org/whl/cu118

# Verify GPU
uv run python -c "import torch; print(f'GPU: {torch.cuda.get_device_name(0) if torch.cuda.is_available() else \"CPU only\"}')"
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
  --model-path models/yolov8-uin.pt \
  > /tmp/spark_job.log 2>&1 &

# 3. Run ingestion manager
uv run python -m src.ingestion.ingestion_manager --config config/cameras.yaml

# 4. Monitor pipeline health
tail -f /tmp/spark_job.log | grep -E "(Stage|Detection|ERROR)"  # Watch Spark progress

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

### Configuration Changes
- **Add cameras**: Edit `config/cameras.yaml` (RTSP URLs, FPS, location)
- **Adjust Spark memory**: Modify `docker-compose.yml` SPARK_WORKER_MEMORY (currently 2G for laptop)
- **Change detection params**: Edit `src/processing/spark_streaming_job.py:L84` (YOLOv8 confidence threshold, tracker config)
- **Use custom models**: Replace `models/yolov8-uin.pt` with your fine-tuned model - ensure class names in model match aggregation (car/motorcycle)

## Project-Specific Patterns

### 1. YOLOv8 + ByteTrack Integration (CRITICAL)
The detection pipeline (`spark_streaming_job.py:L84-119`) uses default ByteTrack settings (no custom config file exists despite code reference to `/app/config/bytetrack_traffic.yaml`).

**Fine-Tuned Model Support**:
```python
# Model classes auto-detected from YOLO model.names
self.vehicle_classes = self.model.names  # e.g., {0: 'car', 1: 'motorbike'}
```

**Tracking ID Handling** (`spark_streaming_job.py:L97-103`):
```python
# ByteTrack may not initialize IDs immediately
if boxes.id is not None:
    track_id = int(boxes.id[i].item())
else:
    # Fallback: generate temp ID from bbox hash
    track_id = hash(tuple(bbox_temp)) % 100000
```

**Class Name Normalization** (`spark_streaming_job.py:L111-113`):
```python
# CRITICAL: Normalize 'motorbike' to 'motorcycle' for aggregation
if class_name == 'motorbike':
    class_name = 'motorcycle'
```

### 2. Spark Streaming Aggregation: Unique Vehicle Counting
**NEVER use `count("track_id")`** - it counts every frame appearance! Always use `approx_count_distinct` (`spark_streaming_job.py:L271`):

```python
# ❌ WRONG - inflates counts (car in 100 frames = 100 cars)
.agg(count("track_id").alias("count"))

# ✅ CORRECT - counts unique vehicles (car with ID=5 = 1 car)
.agg(approx_count_distinct("track_id").alias("count"))
```

**Why approx_count_distinct?**:
- Spark Streaming doesn't support exact `countDistinct()` in stateful aggregations
- Uses HyperLogLog (~98% accuracy, much faster)
- Prevents ByteTrack ID-switching from inflating vehicle counts

### 4. Error Handling: Auto-Reconnect Pattern
All network components use exponential backoff reconnection (see `rtsp_ingestion.py:L187-210`):
```python
while self.running:
    if not self.cap or not self.cap.isOpened():
        self.connect_stream()  # Auto-reconnect on failure
        time.sleep(self.reconnect_delay)
```
**When editing**: Always implement reconnection for Kafka/RTSP/DB connections.

### 5. Frame Encoding Convention
Frames are **always base64-encoded JPEG** in Kafka (never raw numpy):
```python
# Encode: rtsp_ingestion.py:L125-127
result, encoded = cv2.imencode('.jpg', frame, [cv2.IMWRITE_JPEG_QUALITY, 80])
frame_base64 = base64.b64encode(encoded).decode('utf-8')

# Decode: spark_streaming_job.py:L64-66
frame_bytes = base64.b64decode(frame_data)
nparr = np.frombuffer(frame_bytes, np.uint8)
frame = cv2.imdecode(nparr, cv2.IMREAD_COLOR)
```

### 6. Database: Star Schema Pattern
PostgreSQL uses dimensional modeling (see `database/postgres_schema.sql`):
- **Fact table**: `fact_traffic` (metrics: car_count, motorcycle_count)
- **Dimensions**: `dim_camera`, `dim_time`
- **Always join via keys**: Use `camera_key` (not `camera_id`) in queries
- **Upsert pattern**: Use `upsert_camera()` function for camera inserts

### 7. Spark UDF Pattern for Detection
YOLOv8 runs as **regular Python UDF** (not pandas_udf due to Arrow issues) returning List[Dict] (`spark_streaming_job.py:L203-230`):
```python
def detect_vehicles_python(camera_id: str, frame_data: str, timestamp: str):
    global _detector_instance  # Singleton per executor
    
    if '_detector_instance' not in globals():
        _detector_instance = VehicleDetectorTracker(model_path, use_gpu=True)
    
    detections = _detector_instance.process_frame(camera_id, frame_data)
    # Returns list of detection dicts
```

**CRITICAL**: Arrow is disabled (`spark.sql.execution.arrow.pyspark.enabled=false`) due to serialization issues with PyTorch/YOLOv8.

## Integration Points

### Kafka Topics & Message Formats
- **Input**: `traffic.frames.raw` - Partitioned by camera_id
  ```json
  {"camera_id": "CCTV-GATE-01", "timestamp": "2025-10-31T...", 
   "frame_data": "<base64_jpeg>", "frame_number": 123}
  ```
- **Output**: `traffic-output` (or `traffic.counts` in some configs)
  ```json
  {"camera_id": "CCTV-GATE-01", "timestamp": "2025-10-31T...",
   "car_count": 5, "motorcycle_count": 2, "window_end": "..."}
  ```

### External Dependencies
- **YOLOv8 model**: Auto-downloaded to `models/yolov8n.pt` by `scripts/download_model.py`
- **RTSP cameras**: Configure in `config/cameras.yaml` - supports any RTSP-compatible CCTV
- **Grafana dashboards**: Pre-configured JSON in `grafana/dashboards/` (datasource: PostgreSQL)

## Critical Files to Understand

- **Data flow entry**: `src/ingestion/rtsp_ingestion.py:L187-250` (main loop)
- **Detection logic**: `src/processing/spark_streaming_job.py:L50-105` (YOLOv8+ByteTrack)
- **Database schema**: `database/postgres_schema.sql` (star schema, upsert functions)
- **Container config**: `docker-compose.yml` (memory limits crucial for laptop deployment)
- **Migration guide**: `LIGHTWEIGHT_VERSION.md` (explains PostgreSQL vs SQL Server changes)

## Testing Conventions

- **Unit tests**: Mock external dependencies (Kafka, OpenCV, YOLOv8)
- **Integration tests**: Use `docker compose` - see `tests/test_integration.py:L57-80`
- **Always test with**: `pytest tests/` (not `uv run python -m unittest`)

## Common Pitfalls

1. **Don't exceed 8GB RAM**: Adjust `docker-compose.yml` memory limits if adding services
2. **PostgreSQL not SQL Server**: Use `psycopg2` syntax (`LIMIT` not `TOP`, `%s` placeholders)
3. **Spark checkpoint location**: Must be persistent (`/tmp/spark-checkpoint` mounted in container)
4. **Camera partition key**: Changing this breaks ordered processing - keep `camera_id` as key
5. **Vehicle counting**: Always use `approx_count_distinct("track_id")`, never `count("track_id")` - prevents ID-switching inflation
6. **ByteTrack config reference**: Code references `/app/config/bytetrack_traffic.yaml` but file doesn't exist - uses default ByteTrack settings
7. **PyArrow incompatibility**: Don't enable Arrow with YOLOv8 - causes `sun.misc.Unsafe` serialization errors
8. **Fine-tuned models**: Verify class IDs match your model (0=car, 1=motorcycle for uin.pt, not COCO IDs)
9. **Confidence threshold**: Default 0.25 may miss vehicles - lower to 0.20 for better detection (`conf=0.20` in model.track())
10. **Kafka external access**: Use port 9093 for host connections, not 9092 (Docker internal only)
11. **Spark warnings**: `HDFSBackedStateStoreProvider`, `ResolveWriteToStream`, `UnsupportedOperationChecker` are normal - safe to ignore
