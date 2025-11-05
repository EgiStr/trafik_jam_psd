# Edge-First Architecture Design

**Migration dari Separated Services ke Edge Intelligence**

---

## 📊 Overview Perubahan Arsitektur

### **Arsitektur Lama (v2.1 - Separated Services)**
```
RTSP Cameras 
  → [ingestion_manager.py - Frame capture only] 
  → Kafka(traffic.frames.raw - Base64 JPEG frames)
  → [tracker_service.py - YOLOv11 + ByteTrack + Redis] 
  → Kafka(traffic.detections - JSON metadata)
  → [aggregation_job.py - Spark Streaming] 
  → PostgreSQL → Grafana
```

**Masalah:**
- **Kafka Bandwidth**: Mengirim frame ~50-100KB per frame menghabiskan bandwidth
- **Latency**: 3-hop processing (Ingestion → Tracker → Aggregation) menambah latency ~500ms
- **Resource Duplication**: Ingestion dan Tracker berjalan sebagai services terpisah

---

### **Arsitektur Baru (v3.0 - Edge Intelligence)**
```
RTSP Cameras 
  → [Edge Node: ingestion_manager.py - YOLOv11 + ByteTrack + Redis] 
  → Kafka(traffic.detections - JSON metadata only)
  → [Spark Streaming - Stateful Counting dengan mapGroupsWithState] 
  → PostgreSQL → Grafana
```

**Keuntungan:**
- ✅ **Reduced Network Load**: Hanya kirim metadata JSON (~500 bytes vs 50KB frame)
- ✅ **Lower Latency**: 2-hop processing (Edge → Aggregation), hemat ~300ms
- ✅ **Edge Intelligence**: Detection + Tracking di edge, tidak perlu cloud GPU
- ✅ **Scalability**: Setiap camera node independen, bisa scale horizontal
- ✅ **Cost Efficient**: Kurangi beban cloud/server, edge processing lebih murah

---

## 🧠 Komponen Sistem Baru

### **1. Edge Node (ingestion_manager.py - ENHANCED)**

**Fungsi:**
- Capture RTSP video stream via OpenCV
- **YOLOv11 detection** langsung di edge (cars & motorcycles)
- **ByteTrack tracking** untuk persistent vehicle IDs
- **Line crossing detection** untuk counting logic
- **Redis state persistence** untuk ByteTrack state
- Publish **detection metadata (JSON)** ke Kafka

**Input:** RTSP video stream
**Output:** Kafka topic `traffic.detections` (JSON metadata)

**Detection Metadata Format:**
```json
{
  "camera_id": "CCTV-GATE-01",
  "timestamp": "2025-11-04T10:23:45.123Z",
  "track_id": 10042,
  "vehicle_class": "car",
  "confidence": 0.93,
  "bbox": [120, 340, 280, 450],
  "line_crossed": true,
  "frame_number": 1234
}
```

**Key Points:**
- YOLOv11 fine-tuned model: `models/yolov11_finetuned.pt` (class 0=car, 1=motorcycle)
- ByteTrack dengan Redis persistence untuk state recovery
- Camera-specific ID offsets (10000 per camera) untuk prevent collisions
- Line crossing logic: Simpan bounding box center Y dari frame sebelumnya, compare dengan frame sekarang

---

### **2. Kafka Layer (SIMPLIFIED)**

**Topics:**
- ~~`traffic.frames.raw`~~ → **DIHAPUS** (tidak perlu kirim frame lagi)
- `traffic.detections` → **Detection metadata JSON**

**Partitioning Strategy:**
- Partition key: `camera_id` untuk ordered processing per camera
- Replication factor: 1 (laptop deployment)
- Retention: 24 hours (untuk replay/debugging)

**Message Size Comparison:**
- Lama: ~50-100KB per frame (Base64 JPEG)
- Baru: ~500 bytes per detection (JSON metadata)
- **Hemat bandwidth ~99%!**

---

### **3. Spark Structured Streaming (STATEFUL PROCESSING)**

**Fungsi:**
- Consume `traffic.detections` dari Kafka
- **Stateful counting** menggunakan `mapGroupsWithState` atau `flatMapGroupsWithState`
- Count hanya vehicles dengan `line_crossed=True`
- Window aggregation per 5 detik dengan watermark 10 detik
- Write hasil ke PostgreSQL `fact_traffic` table

**Stateful Processing Strategy:**
Gunakan `flatMapGroupsWithState` dengan:
- **Group Key**: `(camera_id, window_start)`
- **State**: Track IDs yang sudah dihitung per window
- **Output Mode**: Update (untuk real-time dashboard)
- **Timeout**: ProcessingTimeTimeout (10 minutes)

**Pseudocode:**
```python
def count_vehicles_stateful(camera_id, detections_iter, state):
    """
    Stateful function untuk count vehicles yang line_crossed=True.
    State menyimpan set of track_ids yang sudah dihitung.
    """
    # Load state (set of counted track_ids)
    counted_ids = state.get() if state.exists() else set()
    
    car_count = 0
    motorcycle_count = 0
    
    for detection in detections_iter:
        # Hanya count jika line_crossed=True dan track_id belum dihitung
        if detection.line_crossed and detection.track_id not in counted_ids:
            if detection.vehicle_class == "car":
                car_count += 1
            elif detection.vehicle_class == "motorcycle":
                motorcycle_count += 1
            
            counted_ids.add(detection.track_id)
    
    # Update state
    state.update(counted_ids)
    
    # Yield hasil count
    yield (camera_id, car_count, motorcycle_count)

# Spark Streaming query
detections_df.groupByKey(lambda x: (x.camera_id, x.window_start)) \
    .flatMapGroupsWithState(
        count_vehicles_stateful,
        outputMode=OutputMode.Update(),
        stateEncoder=Encoders.bean(Set[Int]),
        outputEncoder=Encoders.bean(VehicleCount),
        timeoutConf=GroupStateTimeout.ProcessingTimeTimeout
    )
```

**Window Configuration:**
- Window duration: 5 seconds (untuk frequent updates)
- Watermark: 10 seconds (untuk handle late data)
- Trigger: processingTime='5 seconds'

---

### **4. PostgreSQL Data Warehouse (UPDATED SCHEMA)**

**Schema Update:**
```sql
-- Add line crossing count column
ALTER TABLE fact_traffic 
ADD COLUMN line_crossed_count INTEGER DEFAULT 0;

-- Update unique constraint untuk support window-based counting
ALTER TABLE fact_traffic 
DROP CONSTRAINT IF EXISTS fact_traffic_camera_timestamp_unique;

CREATE UNIQUE INDEX fact_traffic_camera_window_unique 
ON fact_traffic (camera_key, DATE_TRUNC('second', timestamp));
```

**Upsert Logic:**
```sql
INSERT INTO fact_traffic (camera_key, timestamp, car_count, motorcycle_count, line_crossed_count)
VALUES (%s, %s, %s, %s, %s)
ON CONFLICT (camera_key, DATE_TRUNC('second', timestamp))
DO UPDATE SET
    car_count = fact_traffic.car_count + EXCLUDED.car_count,
    motorcycle_count = fact_traffic.motorcycle_count + EXCLUDED.motorcycle_count,
    line_crossed_count = fact_traffic.line_crossed_count + EXCLUDED.line_crossed_count;
```

---

### **5. Grafana Dashboard (ENHANCED)**

**New Metrics:**
- Total vehicles crossed per camera (line crossing count)
- Average crossing rate per hour/day
- Peak traffic hours heatmap
- Anomaly detection (sudden traffic spike)

**Query Example:**
```sql
SELECT 
    camera_id,
    DATE_TRUNC('hour', timestamp) as hour,
    SUM(line_crossed_count) as total_crossed,
    AVG(car_count) as avg_cars,
    AVG(motorcycle_count) as avg_motorcycles
FROM fact_traffic f
JOIN dim_camera c ON f.camera_key = c.camera_key
WHERE timestamp > NOW() - INTERVAL '24 hours'
GROUP BY camera_id, hour
ORDER BY hour DESC;
```

---

## 🔄 Data Flow Comparison

### **Lama (v2.1):**
```
Frame (50KB) → Kafka → Tracker → Detection (500B) → Kafka → Spark → PostgreSQL
Latency: ~800ms | Kafka Load: ~500MB/s (10 cameras @ 15fps)
```

### **Baru (v3.0):**
```
Frame (edge-only) → Detection (500B) → Kafka → Spark (stateful) → PostgreSQL
Latency: ~500ms | Kafka Load: ~75KB/s (10 cameras @ 15fps)
```

**Improvement:**
- ⚡ **Latency**: -37.5% (800ms → 500ms)
- 📉 **Kafka Load**: -99.9% (500MB/s → 75KB/s)
- 💰 **Cost**: Edge processing lebih murah dari cloud GPU

---

## 📝 Implementation Checklist

### **Phase 1: Edge Enhancement** ✅
- [x] Merge `tracker_service.py` ke `ingestion_manager.py`
- [x] Tambahkan line crossing detection logic
- [x] Update Kafka producer untuk kirim detection metadata (bukan frame)
- [x] Test memory footprint edge node (<2GB per camera)

### **Phase 2: Spark Stateful Processing**
- [ ] Implement `flatMapGroupsWithState` untuk counting
- [ ] Setup watermark dan window configuration
- [ ] Test state recovery dan fault tolerance
- [ ] Optimize checkpoint interval

### **Phase 3: Database & Dashboard**
- [ ] Update PostgreSQL schema (add line_crossed column)
- [ ] Migrate existing data (if needed)
- [ ] Update Grafana dashboard dengan new metrics
- [ ] Setup alerting untuk traffic anomalies

### **Phase 4: Testing & Optimization**
- [ ] Load testing: 10 cameras @ 15fps
- [ ] Latency testing: measure end-to-end delay
- [ ] Memory profiling: ensure <5.5GB total RAM
- [ ] Failover testing: Redis/Kafka/Spark crashes

---

## 🚀 Deployment Strategy

### **Rolling Update:**
1. Deploy new `ingestion_manager.py` (edge node) dengan YOLO+ByteTrack
2. Update Kafka topics (remove `traffic.frames.raw`, keep `traffic.detections`)
3. Deploy new `aggregation_job.py` dengan stateful processing
4. Update PostgreSQL schema
5. Update Grafana dashboard
6. Monitor metrics: latency, throughput, memory usage
7. Rollback jika ada issue (keep old containers running)

### **Rollback Plan:**
- Keep old services (`tracker_service.py`) dalam standby mode
- Switch Kafka topics kembali ke `traffic.frames.raw` jika diperlukan
- Revert PostgreSQL schema changes

---

## 🎯 Success Criteria

✅ **Performance:**
- Latency: <500ms end-to-end (RTSP → PostgreSQL)
- Throughput: 10 cameras @ 15fps tanpa bottleneck
- Memory: <5.5GB total (all services combined)

✅ **Reliability:**
- Uptime: >99.5% (with Redis failover)
- State recovery: ByteTrack state restore after crash
- Zero data loss: Kafka + Spark checkpoint

✅ **Scalability:**
- Support 50+ cameras dengan horizontal scaling
- Edge nodes independen (tidak share resources)

---

## 📚 References

- Apache Spark Structured Streaming: https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide
- `mapGroupsWithState` API: Stateful processing untuk tracking counted IDs
- `flatMapGroupsWithState` API: Output multiple records per group
- Kafka Python: https://github.com/dpkp/kafka-python
- YOLOv11: Ultralytics YOLO API
- ByteTrack: State-of-the-art MOT with Redis persistence

---

**Conclusion:**
Migrasi ke Edge Intelligence Architecture memberikan **latency lebih rendah**, **bandwidth lebih efisien**, dan **biaya operasional lebih murah** sambil mempertahankan akurasi tracking dan counting.
