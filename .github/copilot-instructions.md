# Real-Time Traffic Flow Analysis System - AI Agent Guide

## Architecture: Separated Services + Kappa Architecture

**Critical Context**: Real-time traffic analysis with separated services architecture (v2.1) optimized for laptop deployment (~5.5GB RAM). Processes RTSP video streams through: Ingestion → Kafka → StatefulTracker → Kafka → Spark Aggregation → PostgreSQL.

### Current Data Flow & Service Boundaries (v2.1)
```
RTSP Cameras → [ingestion_manager.py] → Kafka(traffic.frames.raw)
→ [tracker_service.py + YOLOv11 + ByteTrack + Redis] → Kafka(traffic.detections)
→ [aggregation_job.py + Spark Streaming] → PostgreSQL(star schema) → Grafana
```

**Key Design Decisions**:
- **Separated Services**: Tracking ≠ Aggregation for stateful tracking persistence
- **Redis State Persistence**: ByteTrack state survives service restarts with circuit breaker pattern
- **camera_id as Kafka partition key** ensures ordered frame processing per camera
- **PostgreSQL replaces SQL Server** for lightweight deployment (saves ~1.8GB RAM)
- **Direct Spark Writes**: foreachBatch writes directly to PostgreSQL using `psycopg2.extras.execute_values`
- **LZ4 + Base64 JPEG encoding** in Kafka for cross-platform compatibility (LZ4 compression with Base64 fallback)
- **Camera-specific ID offsets** prevent track ID collisions across cameras
- **Fine-tuned YOLOv11 model** optimized for cars (class 0) and motorcycles (class 1) only

### Why Separated Services?
Traditional Kappa architecture (streaming-first with optional batch views) can work for stateless processing, but vehicle tracking requires persistent state across frames. Separating tracking from aggregation provides several benefits:

- **Stateful Tracking Isolation**: ByteTrack maintains object trajectories across frames; separating this into its own service with Redis persistence ensures tracking state survives service restarts or crashes
- **Fault Tolerance**: If aggregation fails, tracking can continue independently; if tracking fails, historical data remains intact
- **Independent Scaling**: Tracking (CPU/GPU intensive) can scale separately from aggregation (memory/network intensive)
- **Laptop Deployment Optimization**: Separated services fit within ~5.5GB RAM limits, with each service having predictable memory usage
- **Development Velocity**: Teams can work on tracking algorithms without affecting aggregation logic, and vice versa

## Developer Workflows

### Quick Start (Primary Method - Always Use This!)
```bash
./scripts/quick_start.sh  # Auto-installs UV, detects GPU, downloads YOLOv11, starts Docker
```
**Never use pip directly** - this project uses [UV package manager](https://github.com/astral-sh/uv) (10-100x faster). UV auto-installed by quick_start.sh.

**GPU Support**: Auto-detects NVIDIA GPUs. For older GPUs (GeForce 940M, CUDA 11.8):
```bash
uv pip install torch==2.1.0+cu118 torchvision==0.16.0+cu118 --extra-index-url https://download.pytorch.org/whl/cu118
```

### Manual Service Startup (After Quick Start)
```bash
# Terminal 1: Ingestion
uv run python -m src.ingestion.ingestion_manager --config config/cameras.yaml

# Terminal 2: Tracker Service
uv run python -m src.tracker.tracker_service --kafka-servers localhost:9093 \
  --input-topic traffic.frames.raw --output-topic traffic.detections

# Terminal 3: Spark Aggregation
POSTGRES_HOST=localhost POSTGRES_PORT=5432 POSTGRES_DB=traffic_analytics \
POSTGRES_USER=traffic_user POSTGRES_PASSWORD=traffic_pass \
uv run python -m src.processing.aggregation_job --kafka-servers localhost:9093 \
  --input-topic traffic.detections
```

### Testing & Monitoring
```bash
# Monitor pipeline health
tail -f /tmp/aggregation.log | grep -E "(Batch|Write|ERROR|Successfully)"

# Check data flow via Kafka
uv run python -c "
from kafka import KafkaConsumer
import json
consumer = KafkaConsumer('traffic.detections', bootstrap_servers='localhost:9093',
                         auto_offset_reset='latest', consumer_timeout_ms=5000)
for msg in consumer:
    print(f\"Detections: {len(json.loads(msg.value.decode('utf-8')))}\")
    break
"

# Verify database writes
docker exec -it postgres psql -U traffic_user -d traffic_analytics \
  -c "SELECT COUNT(*) FROM fact_traffic;"
```

## Project-Specific Patterns

### 1. Separated Services Architecture (CRITICAL)
**Ingestion Service**: Reads RTSP streams, encodes frames as LZ4-compressed Base64 JPEG, publishes to Kafka with camera_id as partition key
**Tracker Service**: Stateful YOLOv11 + ByteTrack with Redis persistence, publishes detections
**Aggregation Service**: Stateless Spark Streaming with direct PostgreSQL writes

### 2. RedisStatefulTracker Singleton (CRITICAL)
**Stateful tracking fix**: ByteTrack requires persistent state across frames. Use singleton pattern with Redis and circuit breaker:

```python
class RedisStatefulTracker:
    _instance = None

    def __new__(cls, model_path: str = "models/yolov11_finetuned.pt"):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance
```

**Camera-specific ID offsets** prevent collisions with Redis persistence:
```python
def get_camera_offset(self, camera_id: str) -> int:
    if camera_id not in self.camera_offsets:
        self.camera_offsets[camera_id] = self.next_offset
        self.next_offset += 10000  # Space out offsets
        self._save_camera_offsets()  # Persist to Redis
    return self.camera_offsets[camera_id]
```

**Circuit breaker pattern** for Redis resilience:
```python
def _is_redis_available(self) -> bool:
    if self.redis_circuit_open:
        if time.time() - self.redis_last_failure_time > self.redis_circuit_timeout:
            self.redis_circuit_open = False
            return True
        return False
    return True
```

### 3. Vehicle Counting: approx_count_distinct Only
**NEVER use `count("track_id")`** - counts every frame appearance!

```python
# ❌ WRONG - inflates counts (car in 100 frames = 100 cars)
.agg(count("track_id").alias("count"))

# ✅ CORRECT - counts unique vehicles per window
.agg(approx_count_distinct("track_id").alias("count"))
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

**Direct PostgreSQL writes** from Spark foreachBatch using batch upsert:
```python
# Use psycopg2.extras.execute_values for efficient batch inserts
query = """
INSERT INTO fact_traffic (camera_key, timestamp, car_count, motorcycle_count)
VALUES %s
ON CONFLICT (camera_key, timestamp)
DO UPDATE SET
    car_count = EXCLUDED.car_count,
    motorcycle_count = EXCLUDED.motorcycle_count
"""
psycopg2.extras.execute_values(cursor, query, insert_data)
```

### 5. LZ4 + Base64 Frame Encoding/Decoding
**Cross-platform compatibility** for Kafka transport with compression fallback:

```python
# Encode: ingestion service (LZ4 compression with Base64)
try:
    compressed_frame = lz4.frame.compress(encoded_frame.tobytes())
    frame_data = base64.b64encode(compressed_frame).decode('utf-8')
except Exception:
    frame_data = base64.b64encode(encoded_frame).decode('utf-8')  # Fallback

# Decode: tracker service (LZ4 decompression with Base64 fallback)
try:
    compressed_bytes = base64.b64decode(frame_data)
    frame_bytes = lz4.frame.decompress(compressed_bytes)
except Exception:
    frame_bytes = base64.b64decode(frame_data)  # Fallback to Base64 only
```

### 6. Camera Dimension Management
**Always ensure camera mappings exist** before aggregation:

```python
# Pre-fetch camera mappings in batches
cursor.execute(
    "SELECT camera_id, camera_key FROM dim_camera WHERE camera_id = ANY(%s)",
    (list(camera_ids),)
)
camera_mapping = {row[0]: row[1] for row in cursor.fetchall()}
```

### 7. YOLOv11 Fine-tuned Model Classes
**Critical**: Model trained only for cars and motorcycles:

```python
# YOLOv11 fine-tuned model classes
if class_id == 0:
    class_name = 'car'
elif class_id == 1:
    class_name = 'motorcycle'
else:
    class_name = f'unknown_{class_id}'  # Should not happen
```

## Integration Points

### Kafka Topics & Message Formats
- **traffic.frames.raw**: `{"camera_id": "CCTV-GATE-01", "timestamp": "2025-11-02T...", "frame_data": "<lz4_base64_jpeg>", "frame_number": 123}`
- **traffic.detections**: `{"camera_id": "CCTV-GATE-01", "timestamp": "2025-11-02T...", "track_id": 10001, "vehicle_class": "car", "confidence": 0.93, "frame_number": 123}`

### PostgreSQL Star Schema
- **dim_camera**: Camera metadata (camera_key, camera_id, location, etc.)
- **fact_traffic**: Traffic counts (camera_key, timestamp, car_count, motorcycle_count)
- **Unique constraint**: `(camera_key, timestamp)` for upsert operations

### Redis State Storage
- **Keys**: `tracker_state:{camera_id}` for ByteTrack state (pickled tracker objects)
- **Keys**: `camera_offsets` for ID offset mappings (hash map: camera_id → offset_value)
- **TTL**: None (persistent state with LRU eviction on memory pressure)

## Critical Files to Understand

- **Service entry points**: `src/ingestion/ingestion_manager.py`, `src/tracker/tracker_service.py`, `src/processing/aggregation_job.py`
- **StatefulTracker**: `src/tracker/tracker_service.py:RedisStatefulTracker`
- **Database schema**: `database/postgres_schema.sql`
- **Container config**: `docker-compose.yml` (memory limits critical)
- **Setup automation**: `scripts/quick_start.sh`
- **Model config**: `config/bytetrack_traffic.yaml` (ECCV 2022 optimized parameters)

## Testing Conventions

- **Unit tests**: Mock Kafka, OpenCV, YOLOv11, Redis (see `tests/test_ingestion.py`)
- **Integration tests**: Use `docker compose` for full pipeline testing
- **Always test with**: `pytest tests/` (not `uv run python -m unittest`)
- **GPU testing**: Test both CPU and GPU inference paths

## Common Pitfalls

1. **Memory limits**: Don't exceed 8GB - adjust `docker-compose.yml` memory limits
2. **PostgreSQL constraints**: Add `fact_traffic_camera_timestamp_unique` constraint for upserts
3. **Camera mappings**: Ensure cameras exist in `dim_camera` before aggregation
4. **Spark checkpointing**: Must be persistent (`/tmp/spark-checkpoint` mounted)
5. **Kafka ports**: Use 9093 for host connections, not 9092 (Docker internal)
6. **Vehicle counting**: Always `approx_count_distinct("track_id")`, never `count("track_id")`
7. **PyArrow disabled**: Don't enable Arrow (`spark.sql.execution.arrow.pyspark.enabled=false`)
8. **YOLO model classes**: Verify class IDs match fine-tuned model (0=car, 1=motorcycle)
9. **Window durations**: Use 5-10 second windows for frequent writes
10. **Redis persistence**: Required for ByteTrack state across restarts with circuit breaker
11. **LZ4 compression**: Handle decompression failures gracefully with Base64 fallback
12. **Camera offsets**: Persist offsets to Redis to prevent ID collisions on restart

**Key Design Decisions**:
- **Separated Services**: Tracking ≠ Aggregation for stateful tracking persistence
- **Redis State Persistence**: ByteTrack state survives service restarts
- **camera_id as Kafka partition key** ensures ordered frame processing per camera
- **PostgreSQL replaces SQL Server** for lightweight deployment (saves ~1.8GB RAM)
- **Direct Spark Writes**: foreachBatch writes directly to PostgreSQL (no intermediate services)
- **Base64 JPEG encoding** in Kafka for cross-platform compatibility
- **Camera-specific ID offsets** prevent track ID collisions across cameras

### Why Separated Services?
Traditional Kappa architecture (streaming-first with optional batch views) can work for stateless processing, but vehicle tracking requires persistent state across frames. Separating tracking from aggregation provides several benefits:

- **Stateful Tracking Isolation**: ByteTrack maintains object trajectories across frames; separating this into its own service with Redis persistence ensures tracking state survives service restarts or crashes
- **Fault Tolerance**: If aggregation fails, tracking can continue independently; if tracking fails, historical data remains intact
- **Independent Scaling**: Tracking (CPU/GPU intensive) can scale separately from aggregation (memory/network intensive)
- **Laptop Deployment Optimization**: Separated services fit within ~5.5GB RAM limits, with each service having predictable memory usage
- **Development Velocity**: Teams can work on tracking algorithms without affecting aggregation logic, and vice versa

## Developer Workflows

### Quick Start (Primary Method - Always Use This!)
```bash
./scripts/quick_start.sh  # Auto-installs UV, detects GPU, downloads YOLOv8, starts Docker
```
**Never use pip directly** - this project uses [UV package manager](https://github.com/astral-sh/uv) (10-100x faster). UV auto-installed by quick_start.sh.

**GPU Support**: Auto-detects NVIDIA GPUs. For older GPUs (GeForce 940M, CUDA 11.8):
```bash
uv pip install torch==2.1.0+cu118 torchvision==0.16.0+cu118 --extra-index-url https://download.pytorch.org/whl/cu118
```

### Manual Service Startup (After Quick Start)
```bash
# Terminal 1: Ingestion
uv run python -m src.ingestion.ingestion_manager --config config/cameras.yaml

# Terminal 2: Tracker Service
uv run python -m src.tracker.tracker_service --kafka-servers localhost:9093 \
  --input-topic traffic.frames.raw --output-topic traffic.detections

# Terminal 3: Spark Aggregation
POSTGRES_HOST=localhost POSTGRES_PORT=5432 POSTGRES_DB=traffic_analytics \
POSTGRES_USER=traffic_user POSTGRES_PASSWORD=traffic_pass \
uv run python -m src.processing.aggregation_job --kafka-servers localhost:9093 \
  --input-topic traffic.detections
```

### Testing & Monitoring
```bash
# Monitor pipeline health
tail -f /tmp/aggregation.log | grep -E "(Batch|Write|ERROR|Successfully)"

# Check data flow via Kafka
uv run python -c "
from kafka import KafkaConsumer
import json
consumer = KafkaConsumer('traffic.detections', bootstrap_servers='localhost:9093',
                         auto_offset_reset='latest', consumer_timeout_ms=5000)
for msg in consumer:
    print(f\"Detections: {len(json.loads(msg.value.decode('utf-8')))}\")
    break
"

# Verify database writes
docker exec -it postgres psql -U traffic_user -d traffic_analytics \
  -c "SELECT COUNT(*) FROM fact_traffic;"
```

## Project-Specific Patterns

### 1. Separated Services Architecture (CRITICAL)
**Ingestion Service**: Reads RTSP streams, encodes frames as Base64 JPEG, publishes to Kafka
**Tracker Service**: Stateful YOLOv8 + ByteTrack with Redis persistence, publishes detections
**Aggregation Service**: Stateless Spark Streaming with direct PostgreSQL writes

### 2. RedisStatefulTracker Singleton (CRITICAL)
**Stateful tracking fix**: ByteTrack requires persistent state across frames. Use singleton pattern with Redis:

```python
class RedisStatefulTracker:
    _instance = None

    def __new__(cls, model_path: str = "models/yolov8n.pt"):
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

### 3. Vehicle Counting: approx_count_distinct Only
**NEVER use `count("track_id")`** - counts every frame appearance!

```python
# ❌ WRONG - inflates counts (car in 100 frames = 100 cars)
.agg(count("track_id").alias("count"))

# ✅ CORRECT - counts unique vehicles per window
.agg(approx_count_distinct("track_id").alias("count"))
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

**Direct PostgreSQL writes** from Spark foreachBatch:
```python
# Use psycopg2 for direct writes, not Spark JDBC
def write_to_postgres(batch_df, batch_id):
    pandas_df = batch_df.toPandas()
    # Batch insert with psycopg2.extras.execute_values
    psycopg2.extras.execute_values(cursor, query, insert_data)
```

### 5. Base64 Frame Encoding/Decoding
**Cross-platform compatibility** for Kafka transport:

```python
# Encode: ingestion service
result, encoded = cv2.imencode('.jpg', frame, [cv2.IMWRITE_JPEG_QUALITY, 80])
frame_base64 = base64.b64encode(encoded).decode('utf-8')

# Decode: tracker service
frame_bytes = base64.b64decode(frame_data)
frame = cv2.imdecode(np.frombuffer(frame_bytes, np.uint8), cv2.IMREAD_COLOR)
```

### 6. Camera Dimension Management
**Always ensure camera mappings exist** before aggregation:

```python
# Check camera mapping exists
cursor.execute("SELECT camera_key FROM dim_camera WHERE camera_id = %s", (camera_id,))
if not cursor.fetchone():
    # Insert camera if missing
    cursor.execute("INSERT INTO dim_camera (camera_id, camera_name, location) VALUES (%s, %s, %s)",
                   (camera_id, f"Camera {camera_id}", "Unknown"))
```

## Integration Points

### Kafka Topics & Message Formats
- **traffic.frames.raw**: `{"camera_id": "CCTV-GATE-01", "timestamp": "2025-11-02T...", "frame_data": "<base64_jpeg>", "frame_number": 123}`
- **traffic.detections**: `{"camera_id": "CCTV-GATE-01", "timestamp": "2025-11-02T...", "track_id": 10001, "vehicle_class": "car", "confidence": 0.93, "frame_number": 123}`

### PostgreSQL Star Schema
- **dim_camera**: Camera metadata (camera_key, camera_id, location, etc.)
- **fact_traffic**: Traffic counts (camera_key, timestamp, car_count, motorcycle_count)
- **Unique constraint**: `(camera_key, timestamp)` for upsert operations

**Upsert Logic Example**:
```sql
-- Insert or update traffic counts using ON CONFLICT
INSERT INTO fact_traffic (camera_key, timestamp, car_count, motorcycle_count)
VALUES (%s, %s, %s, %s)
ON CONFLICT (camera_key, timestamp)
DO UPDATE SET
    car_count = EXCLUDED.car_count,
    motorcycle_count = EXCLUDED.motorcycle_count;
```

**Batch Insert Pattern** (used in Spark foreachBatch):
```python
# In aggregation_job.py write_to_postgres function
query = """
INSERT INTO fact_traffic (camera_key, timestamp, car_count, motorcycle_count)
VALUES %s
ON CONFLICT (camera_key, timestamp)
DO UPDATE SET
    car_count = EXCLUDED.car_count,
    motorcycle_count = EXCLUDED.motorcycle_count
"""
# insert_data is list of tuples: [(camera_key, timestamp, car_count, motorcycle_count), ...]
psycopg2.extras.execute_values(cursor, query, insert_data)
```

### Redis State Storage
- **Keys**: `tracker_state:{camera_id}` for ByteTrack state (stores serialized tracker objects per camera)
- **Keys**: `camera_offsets` for ID offset mappings (hash map: camera_id → offset_value)
- **TTL**: None (persistent state)

**Key Patterns & Usage**:
```python
# Store ByteTrack state for a camera
redis_client.set(f"tracker_state:{camera_id}", pickle.dumps(tracker_state))

# Retrieve state (with fallback to new tracker if missing)
state_data = redis_client.get(f"tracker_state:{camera_id}")
if state_data:
    tracker = pickle.loads(state_data)
else:
    tracker = ByteTrack()  # Initialize new tracker

# Manage camera offsets
offset = redis_client.hget("camera_offsets", camera_id)
if not offset:
    offset = redis_client.hincrby("camera_offsets", "next_offset", 10000)
    redis_client.hset("camera_offsets", camera_id, offset)
```

## Critical Files to Understand

- **Service entry points**: `src/ingestion/ingestion_manager.py`, `src/tracker/tracker_service.py`, `src/processing/aggregation_job.py`
- **StatefulTracker**: `src/tracker/tracker_service.py:RedisStatefulTracker`
- **Database schema**: `database/postgres_schema.sql`
- **Container config**: `docker-compose.yml` (memory limits critical)
- **Setup automation**: `scripts/quick_start.sh`

## Testing Conventions

- **Unit tests**: Mock Kafka, OpenCV, YOLOv8, Redis
- **Integration tests**: Use `docker compose` for full pipeline testing
- **Always test with**: `pytest tests/` (not `uv run python -m unittest`)
- **GPU testing**: Test both CPU and GPU inference paths

## Common Pitfalls

1. **Memory limits**: Don't exceed 8GB - adjust `docker-compose.yml` memory limits
2. **PostgreSQL constraints**: Add `fact_traffic_camera_timestamp_unique` constraint for upserts
3. **Camera mappings**: Ensure cameras exist in `dim_camera` before aggregation
4. **Spark checkpointing**: Must be persistent (`/tmp/spark-checkpoint` mounted)
5. **Kafka ports**: Use 9093 for host connections, not 9092 (Docker internal)
6. **Vehicle counting**: Always `approx_count_distinct("track_id")`, never `count("track_id")`
7. **PyArrow disabled**: Don't enable Arrow (`spark.sql.execution.arrow.pyspark.enabled=false`)
8. **YOLO model classes**: Verify class IDs match (0=car, 1=motorcycle for yolov8n.pt)
9. **Window durations**: Use 5-10 second windows for frequent writes
10. **Redis persistence**: Required for ByteTrack state across restarts
