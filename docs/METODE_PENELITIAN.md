# BAB III
# METODE PENELITIAN

## 3.2 Arsitektur Sistem

### 3.2.1 Edge Intelligence Architecture (v3.0)

Sistem ini mengadopsi arsitektur **Edge Intelligence** yang mengoptimalkan pemrosesan di sisi edge (per-kamera) untuk mengurangi bandwidth jaringan dan latensi.

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    ARSITEKTUR EDGE INTELLIGENCE v3.0                         │
└─────────────────────────────────────────────────────────────────────────────┘

┌──────────────┐     ┌─────────────────────────────────────┐     ┌──────────────┐
│  CCTV/RTSP   │────▶│  EDGE NODE (per-kamera)             │────▶│    KAFKA     │
│  Stream      │     │  ┌─────────────────────────────────┐│     │  (metadata)  │
│              │     │  │ 1. OpenCV Frame Capture         ││     │              │
│  1920x1080   │     │  │ 2. YOLOv11 Detection            ││     │ traffic.     │
│  @ 24 fps    │     │  │ 3. ByteTrack Tracking           ││     │ detections   │
│              │     │  │ 4. Line Crossing Detection      ││     │              │
└──────────────┘     │  │ 5. Redis State Persistence      ││     └──────┬───────┘
                     │  └─────────────────────────────────┘│            │
                     └─────────────────────────────────────┘            │
                                                                        ▼
┌──────────────┐     ┌─────────────────────────────────────┐     ┌──────────────┐
│   GRAFANA    │◀────│  SPARK STRUCTURED STREAMING         │◀────│    KAFKA     │
│  Dashboard   │     │  ┌─────────────────────────────────┐│     │  Consumer    │
│              │     │  │ 1. Consume Detections           ││     │              │
│  Real-time   │     │  │ 2. Window Aggregation (10s)     ││     │              │
│  Monitoring  │     │  │ 3. approx_count_distinct        ││     │              │
│              │     │  │ 4. foreachBatch → PostgreSQL    ││     │              │
└──────────────┘     │  └─────────────────────────────────┘│     └──────────────┘
       ▲             └─────────────────────────────────────┘
       │                              │
       │                              ▼
       │             ┌─────────────────────────────────────┐
       └─────────────│  POSTGRESQL DATA WAREHOUSE          │
                     │  ┌─────────────────────────────────┐│
                     │  │ Star Schema:                    ││
                     │  │ - dim_camera                    ││
                     │  │ - dim_time                      ││
                     │  │ - fact_traffic                  ││
                     │  └─────────────────────────────────┘│
                     └─────────────────────────────────────┘
```

### 3.2.2 Aliran Data (Data Flow)

```
RTSP Camera Stream
       │
       ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│ EDGE NODE: EdgeRTSPIngestion (src/ingestion/edge_rtsp_ingestion.py)          │
│                                                                               │
│ Input:  Video frame (1920x1080 RGB)                                          │
│ Output: JSON metadata (camera_id, timestamp, track_id, vehicle_class,        │
│         confidence, bbox, line_crossed, frame_number)                        │
│                                                                               │
│ Processing Pipeline:                                                          │
│ 1. cv2.VideoCapture() → Read RTSP frame                                      │
│ 2. cv2.resize() → Resize ke 640x640 (YOLO input size)                        │
│ 3. YOLO.track() → Detection + ByteTrack tracking                             │
│ 4. check_line_crossing() → Deteksi penyeberangan garis virtual               │
│ 5. KafkaProducer.send() → Publish metadata ke Kafka                          │
└──────────────────────────────────────────────────────────────────────────────┘
       │
       │ JSON Metadata (~500 bytes per detection)
       ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│ KAFKA BROKER: Topic "traffic.detections"                                      │
│                                                                               │
│ Message Format:                                                               │
│ {                                                                             │
│   "camera_id": "CCTV-GATE-01",                                               │
│   "timestamp": "2025-11-26T10:30:45.123Z",                                   │
│   "track_id": 10042,                                                         │
│   "vehicle_class": "car",                                                    │
│   "confidence": 0.93,                                                        │
│   "bbox": [120, 340, 280, 450],                                              │
│   "line_crossed": true,                                                      │
│   "frame_number": 1234                                                       │
│ }                                                                             │
│                                                                               │
│ Partitioning: camera_id sebagai key (ordered processing per kamera)          │
│ Retention: 24 jam                                                             │
└──────────────────────────────────────────────────────────────────────────────┘
       │
       ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│ SPARK STREAMING: aggregation_job.py                                           │
│                                                                               │
│ Input:  Kafka stream (traffic.detections)                                    │
│ Output: PostgreSQL fact_traffic table                                        │
│                                                                               │
│ Processing Pipeline:                                                          │
│ 1. readStream.format("kafka") → Consume dari Kafka                           │
│ 2. from_json() → Parse JSON ke DataFrame                                     │
│ 3. withWatermark("timestamp", "30 seconds") → Handle late data               │
│ 4. groupBy(window("timestamp", "10 seconds"), "camera_id", "vehicle_class")  │
│ 5. approx_count_distinct("track_id") → Count unique vehicles                 │
│ 6. foreachBatch(write_to_postgres) → Upsert ke PostgreSQL                    │
└──────────────────────────────────────────────────────────────────────────────┘
       │
       ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│ POSTGRESQL: Star Schema Data Warehouse                                        │
│                                                                               │
│ Tables:                                                                       │
│ ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────────────────────┐│
│ │ dim_camera      │  │ dim_time        │  │ fact_traffic                    ││
│ ├─────────────────┤  ├─────────────────┤  ├─────────────────────────────────┤│
│ │ camera_key (PK) │  │ time_key (PK)   │  │ traffic_id (PK)                 ││
│ │ camera_id       │  │ date_value      │  │ camera_key (FK)                 ││
│ │ camera_name     │  │ year            │  │ timestamp                       ││
│ │ location        │  │ month           │  │ car_count                       ││
│ │ latitude        │  │ hour            │  │ motorcycle_count                ││
│ │ longitude       │  │ day_name        │  │ total_count (computed)          ││
│ │ direction       │  │ is_weekend      │  │ created_at                      ││
│ │ road_type       │  │ time_of_day     │  │                                 ││
│ └─────────────────┘  └─────────────────┘  └─────────────────────────────────┘│
│                                                                               │
│ Constraint: UNIQUE(camera_key, timestamp) untuk operasi upsert               │
└──────────────────────────────────────────────────────────────────────────────┘
```

---

## 3.3 Lokasi dan Objek Penelitian

### 3.3.1 Lokasi Penelitian
- **Lokasi**: Persimpangan UIN Raden Intan Lampung
- **Sumber Data**: Kamera CCTV dengan protokol RTSP/HLS
- **URL Stream**: `http://stream.cctv.malangkota.go.id/WebRTCApp/streams/564510132783646943412082.m3u8`

### 3.3.2 Spesifikasi Kamera
| Parameter | Nilai |
|-----------|-------|
| Resolusi Input | 1920x1080 pixels |
| Frame Rate | 24 fps |
| Protokol | RTSP/HLS |
| Format | H.264/MJPEG |

### 3.3.3 Objek Deteksi
Sistem ini difokuskan untuk mendeteksi dua kelas kendaraan:
1. **Mobil (Car)** - Class ID: 0
2. **Motor (Motorcycle)** - Class ID: 1

---

## 3.4 Spesifikasi Perangkat

### 3.4.1 Perangkat Keras
| Komponen | Spesifikasi Minimum | Rekomendasi |
|----------|---------------------|-------------|
| CPU | Intel i5 / AMD Ryzen 5 (4 cores) | Intel i7 / AMD Ryzen 7 (8 cores) |
| RAM | 8 GB | 16 GB |
| Storage | 50 GB SSD | 100 GB SSD |
| GPU | - (opsional) | NVIDIA GPU dengan CUDA 11.8+ |

### 3.4.2 Perangkat Lunak
| Komponen | Versi | Fungsi |
|----------|-------|--------|
| Python | 3.9+ | Bahasa pemrograman utama |
| Docker | 20.10+ | Containerization platform |
| Apache Kafka | 7.4.0 | Message broker untuk streaming |
| Apache Spark | 3.5.0 | Distributed processing engine |
| PostgreSQL | 15 | Relational database |
| Redis | 7.0+ | State persistence untuk ByteTrack |
| Grafana | 10.0+ | Real-time visualization |

### 3.4.3 Library dan Dependencies
```
# Core Dependencies
numpy>=1.24.0,<2.0
opencv-python>=4.8.0
pandas>=2.0.0
pyyaml>=6.0

# Machine Learning
ultralytics>=8.0.0 (YOLOv8/v11)
torch>=2.0.0,<2.2.0
torchvision>=0.15.0,<0.17.0

# Big Data
kafka-python>=2.0.2
pyspark==3.5.0
psycopg2-binary>=2.9.0

# State Management
redis>=7.0.1
lz4>=4.4.4
```

---

    ## 3.5 Tahapan Penelitian

    ### 3.5.1 Diagram Alur Penelitian

    ```
    ┌─────────────────────────────────────────────────────────────────────────────┐
    │                         TAHAPAN PENELITIAN                                   │
    └─────────────────────────────────────────────────────────────────────────────┘

    ┌──────────────────┐     ┌──────────────────┐     ┌──────────────────┐
    │ TAHAP 1:         │     │ TAHAP 2:         │     │ TAHAP 3:         │
    │ Analisis         │────▶│ Perancangan      │────▶│ Implementasi     │
    │ Kebutuhan        │     │ Arsitektur       │     │ Sistem           │
    │                  │     │                  │     │                  │
    │ - Studi literatur│     │ - Desain edge    │     │ - Konfigurasi    │
    │ - Analisis CCTV  │     │   intelligence   │     │   infrastruktur  │
    │ - Identifikasi   │     │ - Desain data    │     │ - Fine-tune YOLO │
    │   requirements   │     │   flow           │     │ - Integrasi      │
    │                  │     │ - Desain schema  │     │   komponen       │
    └──────────────────┘     └──────────────────┘     └──────────────────┘
                                                            │
                                                            ▼
    ┌──────────────────┐     ┌──────────────────┐     ┌──────────────────┐
    │ TAHAP 6:         │     │ TAHAP 5:         │     │ TAHAP 4:         │
    │ Dokumentasi &    │◀────│ Analisis &       │◀────│ Pengujian &      │
    │ Pelaporan        │     │ Optimasi         │     │ Evaluasi         │
    │                  │     │                  │     │                  │
    │ - Penulisan      │     │ - Analisis hasil │     │ - Unit testing   │
    │   laporan        │     │ - Parameter      │     │ - Integration    │
    │ - Kesimpulan     │     │   tuning         │     │   testing        │
    │ - Rekomendasi    │     │ - Optimasi       │     │ - Evaluasi       │
    │                  │     │   performa       │     │   performa       │
    └──────────────────┘     └──────────────────┘     └──────────────────┘
    ```

    ### 3.5.2 Detail Tahapan

    #### **Tahap 1: Analisis Kebutuhan**
    1. **Studi Literatur**
    - Kajian arsitektur Kappa untuk pemrosesan data streaming
    - Analisis model deteksi objek YOLO dan evolusinya
    - Studi algoritma pelacakan objek ByteTrack

    2. **Analisis Sumber Data**
    - Evaluasi ketersediaan dan kualitas stream CCTV
    - Analisis karakteristik lalu lintas di lokasi penelitian
    - Identifikasi tantangan teknis (pencahayaan, sudut kamera, oklusi)

    3. **Identifikasi Kebutuhan Fungsional**
    - FR-01: Sistem dapat menangkap video stream dari kamera CCTV
    - FR-02: Sistem dapat mendeteksi kendaraan (mobil dan motor)
    - FR-03: Sistem dapat melacak kendaraan antar frame
    - FR-04: Sistem dapat menghitung kendaraan yang melewati garis virtual
    - FR-05: Sistem dapat menyimpan data ke database
    - FR-06: Sistem dapat menampilkan dashboard real-time

    #### **Tahap 2: Perancangan Arsitektur**
    1. **Desain Edge Intelligence**
    - Pemilihan model YOLOv11 untuk deteksi
    - Integrasi ByteTrack untuk tracking
    - Desain line crossing detection algorithm

    2. **Desain Data Pipeline**
    - Kafka topology untuk message routing
    - Spark streaming job untuk agregasi
    - PostgreSQL schema untuk data warehouse

    3. **Desain Persistence Layer**
    - Redis untuk state persistence ByteTrack
    - PostgreSQL star schema untuk analytics

    #### **Tahap 3: Implementasi Sistem**
    1. **Setup Infrastruktur**
    ```bash
    # Start semua services dengan Docker Compose
    docker compose up -d
    
    # Verifikasi services
    docker compose ps
    ```

    2. **Implementasi Edge Node**
    - File: `src/ingestion/edge_rtsp_ingestion.py`
    - Komponen: RTSP capture, YOLO detection, ByteTrack, Line crossing

    3. **Implementasi Aggregation Job**
    - File: `src/processing/aggregation_job.py`
    - Komponen: Kafka consumer, Window aggregation, PostgreSQL writer

    #### **Tahap 4: Pengujian dan Evaluasi**
    1. **Unit Testing**
    ```bash
    pytest tests/ -v
    ```

    2. **Integration Testing**
    - End-to-end pipeline testing
    - Fault tolerance testing

    3. **Performance Evaluation**
    - YOLO inference speed evaluation
    - Kafka throughput measurement
    - End-to-end latency analysis

    ---

## 3.6 Implementasi Komponen Utama

### 3.6.1 Edge RTSP Ingestion dengan YOLOv11 + ByteTrack

```python
# src/ingestion/edge_rtsp_ingestion.py

class EdgeRTSPIngestion:
    """
    Edge-based RTSP ingestion dengan YOLOv11 + ByteTrack + Line Crossing Detection.
    Memproses frame di edge dan publish detection metadata ke Kafka.
    """
    
    def __init__(
        self,
        camera_id: str,
        rtsp_url: str,
        kafka_bootstrap_servers: str,
        kafka_topic: str = "traffic.detections",
        target_fps: int = 15,
        model_path: str = "models/yolov11_finetuned.pt",
        redis_host: str = "localhost",
        redis_port: int = 6379,
        line_position: float = 0.6,  # Garis di 60% tinggi frame
        line_margin: int = 20        # Margin dalam pixel
    ):
        # Inisialisasi YOLO model
        self.model = YOLO(model_path)
        if torch.cuda.is_available():
            self.model.to('cuda')
        
        # Inisialisasi Kafka producer
        self.producer = KafkaProducer(
            bootstrap_servers=kafka_bootstrap_servers,
            key_serializer=lambda k: k.encode('utf-8'),
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            acks='all'
        )
        
        # Redis untuk state persistence
        self.redis_client = redis.Redis(host=redis_host, port=redis_port)
        
        # Line crossing tracking
        self.track_positions = {}  # track_id -> previous_y_center
        self.crossed_tracks = set()  # Track IDs yang sudah crossing
    
    def process_frame(self, frame: np.ndarray, timestamp: str) -> List[Dict]:
        """
        Process frame dengan YOLOv11 + ByteTrack + Line Crossing Detection.
        """
        # Resize ke 640x640 (YOLO input size)
        resized_frame = cv2.resize(frame, (640, 640))
        
        # Run YOLOv11 detection dengan ByteTrack
        results = self.model.track(
            source=resized_frame,
            tracker="config/bytetrack_traffic.yaml",
            persist=True,
            conf=0.10,
            iou=0.5,
            classes=[0, 1],  # car, motorcycle
            verbose=False
        )
        
        detections = []
        for box in results[0].boxes:
            track_id = int(box.id[0].item()) + self.camera_offset
            class_id = int(box.cls[0].item())
            class_name = 'car' if class_id == 0 else 'motorcycle'
            confidence = float(box.conf[0].item())
            bbox = box.xyxy[0].tolist()
            
            # Check line crossing
            line_crossed = self.check_line_crossing(track_id, bbox)
            
            detections.append({
                'camera_id': self.camera_id,
                'timestamp': timestamp,
                'track_id': track_id,
                'vehicle_class': class_name,
                'confidence': confidence,
                'bbox': bbox,
                'line_crossed': line_crossed,
                'frame_number': self.frame_count
            })
        
        return detections
    
    def check_line_crossing(self, track_id: int, bbox: List[float]) -> bool:
        """
        Deteksi apakah kendaraan telah melewati garis virtual.
        Menggunakan hysteresis untuk menghindari deteksi ganda.
        """
        if track_id in self.crossed_tracks:
            return False
        
        center_y = (bbox[1] + bbox[3]) / 2.0
        
        if track_id in self.track_positions:
            prev_y = self.track_positions[track_id]
            
            # Crossing dari atas ke bawah
            if prev_y < self.line_y and center_y >= self.line_y:
                self.crossed_tracks.add(track_id)
                self.track_positions[track_id] = center_y
                return True
        
        self.track_positions[track_id] = center_y
        return False
```

### 3.6.2 ByteTrack Configuration

```yaml
# config/bytetrack_traffic.yaml
# Parameter optimal dari paper ByteTrack ECCV 2022

tracker_type: bytetrack

# Threshold untuk aktivasi track
track_high_thresh: 0.3
track_low_thresh: 0.05
new_track_thresh: 0.6

# Buffer untuk track yang hilang sementara
track_buffer: 30  # frames

# IoU threshold untuk matching
match_thresh: 0.8
fuse_score: true
```

### 3.6.3 Spark Aggregation Job

```python
# src/processing/aggregation_job.py

def aggregate_detections(spark, kafka_servers, input_topic, window_duration="10 seconds"):
    """
    Stateless aggregation: consume detections, count vehicles, write ke PostgreSQL.
    """
    # Schema untuk parsing JSON dari Kafka
    detection_schema = StructType([
        StructField("camera_id", StringType(), False),
        StructField("timestamp", StringType(), False),
        StructField("track_id", IntegerType(), False),
        StructField("vehicle_class", StringType(), False),
        StructField("confidence", FloatType(), False),
        StructField("frame_number", IntegerType(), False)
    ])
    
    # Read stream dari Kafka
    df_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_servers) \
        .option("subscribe", input_topic) \
        .option("startingOffsets", "latest") \
        .load()
    
    # Parse JSON
    df_parsed = df_stream.select(
        from_json(col("value").cast("string"), detection_schema).alias("data")
    ).select("data.*")
    
    # Convert timestamp dan add watermark
    df_watermarked = df_parsed \
        .withColumn("timestamp", col("timestamp").cast("timestamp")) \
        .withWatermark("timestamp", "30 seconds")
    
    # CRITICAL: Gunakan approx_count_distinct untuk menghitung unique vehicles
    # JANGAN gunakan count() karena akan menghitung setiap frame
    df_counts = df_watermarked \
        .groupBy(
            window(col("timestamp"), window_duration),
            col("camera_id"),
            col("vehicle_class")
        ) \
        .agg(approx_count_distinct("track_id").alias("count"))
    
    # Conditional aggregation (pivot tidak didukung di streaming)
    df_pivoted = df_counts.groupBy("window.start", "window.end", "camera_id") \
        .agg(
            spark_sum(when(col("vehicle_class") == "car", col("count")).otherwise(0))
                .alias("car_count"),
            spark_sum(when(col("vehicle_class") == "motorcycle", col("count")).otherwise(0))
                .alias("motorcycle_count")
        )
    
    # Write ke PostgreSQL menggunakan foreachBatch
    query = df_pivoted.writeStream \
        .foreachBatch(write_to_postgres) \
        .outputMode("update") \
        .start()
    
    return query

def write_to_postgres(batch_df, batch_id):
    """
    Write batch ke PostgreSQL dengan upsert logic.
    Menggunakan psycopg2.extras.execute_values untuk batch insert.
    """
    pandas_df = batch_df.toPandas()
    
    if pandas_df.empty:
        return
    
    conn = psycopg2.connect(
        host=os.getenv('POSTGRES_HOST', 'localhost'),
        port=os.getenv('POSTGRES_PORT', '5432'),
        database=os.getenv('POSTGRES_DB', 'traffic_analytics'),
        user=os.getenv('POSTGRES_USER', 'traffic_user'),
        password=os.getenv('POSTGRES_PASSWORD', 'traffic_pass')
    )
    
    cursor = conn.cursor()
    
    # Batch upsert dengan ON CONFLICT
    insert_query = """
        INSERT INTO fact_traffic (camera_key, timestamp, car_count, motorcycle_count)
        VALUES %s
        ON CONFLICT (camera_key, timestamp)
        DO UPDATE SET
            car_count = EXCLUDED.car_count,
            motorcycle_count = EXCLUDED.motorcycle_count
    """
    
    # Prepare data
    insert_data = []
    for _, row in pandas_df.iterrows():
        camera_key = get_camera_key(cursor, row['camera_id'])
        if camera_key:
            insert_data.append((
                camera_key,
                row['window_start'],
                int(row['car_count']),
                int(row['motorcycle_count'])
            ))
    
    # Execute batch insert
    psycopg2.extras.execute_values(cursor, insert_query, insert_data)
    conn.commit()
    conn.close()
```

### 3.6.4 PostgreSQL Star Schema

```sql
-- database/postgres_schema.sql

-- Dimension Table: dim_camera
CREATE TABLE dim_camera (
    camera_key SERIAL PRIMARY KEY,
    camera_id VARCHAR(50) NOT NULL UNIQUE,
    camera_name VARCHAR(100) NOT NULL,
    location VARCHAR(200) NOT NULL,
    latitude DECIMAL(10, 8),
    longitude DECIMAL(11, 8),
    direction VARCHAR(50),
    road_type VARCHAR(50),
    status VARCHAR(20) DEFAULT 'Active',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Dimension Table: dim_time
CREATE TABLE dim_time (
    time_key SERIAL PRIMARY KEY,
    date_value DATE NOT NULL,
    year INT NOT NULL,
    month INT NOT NULL,
    hour INT NOT NULL,
    day_name VARCHAR(20) NOT NULL,
    is_weekend BOOLEAN NOT NULL,
    time_of_day VARCHAR(20),
    UNIQUE(date_value, hour)
);

-- Fact Table: fact_traffic
CREATE TABLE fact_traffic (
    traffic_id BIGSERIAL PRIMARY KEY,
    camera_key INT NOT NULL REFERENCES dim_camera(camera_key),
    timestamp TIMESTAMP NOT NULL,
    car_count INT NOT NULL DEFAULT 0 CHECK (car_count >= 0),
    motorcycle_count INT NOT NULL DEFAULT 0 CHECK (motorcycle_count >= 0),
    total_count INT GENERATED ALWAYS AS (car_count + motorcycle_count) STORED,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(camera_key, timestamp)
);

-- Indexes untuk query performance
CREATE INDEX idx_traffic_timestamp ON fact_traffic(timestamp);
CREATE INDEX idx_traffic_camera_timestamp ON fact_traffic(camera_key, timestamp);
```

---

## 3.7 Metode Evaluasi

### 3.7.1 Evaluasi Model YOLOv11

#### **Metrik Evaluasi Deteksi Objek**

| Metrik | Formula | Target |
|--------|---------|--------|
| Precision | TP / (TP + FP) | ≥ 0.85 |
| Recall | TP / (TP + FN) | ≥ 0.85 |
| mAP@50 | Mean AP pada IoU 0.5 | ≥ 0.90 |
| mAP@50-95 | Mean AP pada IoU 0.5-0.95 | ≥ 0.70 |

#### **Metrik Evaluasi Kecepatan Inferensi**

```python
# evaluation/evaluate_yolo_speed.py

class YOLOSpeedEvaluator:
    def benchmark_inference(self, frames, warmup_frames=10):
        """
        Benchmark kecepatan inferensi dan penggunaan resource.
        """
        inference_times = []
        
        # Warmup phase
        for frame in frames[:warmup_frames]:
            self.model(frame, verbose=False)
        
        # Benchmark phase
        for frame in frames[warmup_frames:]:
            start = time.time()
            self.model(frame, verbose=False)
            inference_times.append(time.time() - start)
        
        return {
            'avg_inference_ms': np.mean(inference_times) * 1000,
            'min_inference_ms': np.min(inference_times) * 1000,
            'max_inference_ms': np.max(inference_times) * 1000,
            'fps': 1.0 / np.mean(inference_times),
            'p95_inference_ms': np.percentile(inference_times, 95) * 1000
        }
```

| Metrik | Target |
|--------|--------|
| Average Inference Time | < 50 ms |
| FPS | > 20 fps |
| P95 Latency | < 100 ms |
| GPU Memory Usage | < 4 GB |


---

## 3.8 Konfigurasi Sistem

### 3.8.1 Konfigurasi Kamera

```yaml
# config/cameras.yaml

kafka:
  bootstrap_servers: "localhost:9093"
  topic: "traffic.detections"

redis:
  host: "localhost"
  port: 6379

cameras:
  - camera_id: "CCTV-GATE-01"
    camera_name: "Main Gate Camera 1"
    rtsp_url: "http://stream.cctv.malangkota.go.id/WebRTCApp/streams/564510132783646943412082.m3u8"
    fps: 24
    location: "Main Gate - Entry"
    enabled: true
    model_path: "models/yolov11_finetuned.pt"
    line_position: 0.6  # Garis virtual di 60% tinggi frame
    line_margin: 20     # Margin dalam pixel
```

### 3.8.2 Konfigurasi Docker

```yaml
# docker-compose.yml (services excerpt)

services:
  kafka:
    image: confluentinc/cp-kafka:7.4.0
    ports:
      - "9092:9092"
      - "9093:9093"
    environment:
      KAFKA_LOG_RETENTION_HOURS: 6
      KAFKA_NUM_PARTITIONS: 2
    deploy:
      resources:
        limits:
          memory: 1G

  spark-master:
    image: apache/spark:3.5.0
    ports:
      - "8081:8080"
      - "7077:7077"
    deploy:
      resources:
        limits:
          memory: 1G

  postgres:
    image: postgres:15-alpine
    environment:
      POSTGRES_DB: traffic_analytics
      POSTGRES_USER: traffic_user
      POSTGRES_PASSWORD: traffic_pass
    deploy:
      resources:
        limits:
          memory: 512M

  redis:
    image: redis:7-alpine
    deploy:
      resources:
        limits:
          memory: 256M
```

---

## 3.9 Prosedur Pengujian

### 3.9.1 Pengujian Unit

```bash
# Menjalankan unit tests
pytest tests/ -v --tb=short

# Test dengan coverage
pytest tests/ --cov=src --cov-report=html
```

### 3.9.2 Pengujian Integrasi

```bash
# 1. Start infrastructure
docker compose up -d

# 2. Verify services
docker compose ps

# 3. Run edge ingestion
uv run python -m src.ingestion.ingestion_manager --config config/cameras.yaml

# 4. Run aggregation job (terminal baru)
POSTGRES_HOST=localhost POSTGRES_PORT=5432 POSTGRES_DB=traffic_analytics \
POSTGRES_USER=traffic_user POSTGRES_PASSWORD=traffic_pass \
uv run python -m src.processing.aggregation_job --kafka-servers localhost:9093

# 5. Verify data flow
uv run python -c "
from kafka import KafkaConsumer
import json
c = KafkaConsumer('traffic.detections', bootstrap_servers='localhost:9093', consumer_timeout_ms=5000)
for m in c: print(json.loads(m.value)); break
"

# 6. Check database
docker exec -it postgres psql -U traffic_user -d traffic_analytics \
  -c "SELECT * FROM fact_traffic ORDER BY timestamp DESC LIMIT 5;"
```

### 3.9.3 Pengujian Performa

```bash
# Evaluasi kecepatan YOLO
uv run python evaluation/evaluate_yolo_speed.py \
  --model models/yolov11_finetuned.pt \
  --num-frames 500

# Evaluasi arsitektur Kappa
uv run python evaluation/evaluate_kappa.py \
  --kafka-servers localhost:9093 \
  --duration 300
```

---

## 3.10 Diagram Sequence

```
┌─────────┐     ┌─────────┐     ┌─────────┐     ┌─────────┐     ┌──────────┐
│  CCTV   │     │  Edge   │     │  Kafka  │     │  Spark  │     │PostgreSQL│
│ Camera  │     │  Node   │     │ Broker  │     │Streaming│     │    DB    │
└────┬────┘     └────┬────┘     └────┬────┘     └────┬────┘     └────┬─────┘
     │               │               │               │               │
     │ RTSP Frame    │               │               │               │
     │──────────────▶│               │               │               │
     │               │               │               │               │
     │               │ YOLOv11       │               │               │
     │               │ Detection     │               │               │
     │               │───────┐       │               │               │
     │               │       │       │               │               │
     │               │◀──────┘       │               │               │
     │               │               │               │               │
     │               │ ByteTrack     │               │               │
     │               │ Tracking      │               │               │
     │               │───────┐       │               │               │
     │               │       │       │               │               │
     │               │◀──────┘       │               │               │
     │               │               │               │               │
     │               │ Line Crossing │               │               │
     │               │ Detection     │               │               │
     │               │───────┐       │               │               │
     │               │       │       │               │               │
     │               │◀──────┘       │               │               │
     │               │               │               │               │
     │               │ JSON Metadata │               │               │
     │               │──────────────▶│               │               │
     │               │               │               │               │
     │               │               │ Consume       │               │
     │               │               │──────────────▶│               │
     │               │               │               │               │
     │               │               │               │ Window        │
     │               │               │               │ Aggregation   │
     │               │               │               │───────┐       │
     │               │               │               │       │       │
     │               │               │               │◀──────┘       │
     │               │               │               │               │
     │               │               │               │ Upsert        │
     │               │               │               │──────────────▶│
     │               │               │               │               │
     │               │               │               │   Success     │
     │               │               │               │◀──────────────│
     │               │               │               │               │
```

---

## 3.11 Ringkasan Metode

| Aspek | Metode/Teknologi |
|-------|------------------|
| **Arsitektur** | Edge Intelligence + Kappa Architecture |
| **Deteksi Objek** | YOLOv11 fine-tuned (2 classes: car, motorcycle) |
| **Pelacakan Objek** | ByteTrack dengan Redis state persistence |
| **Message Broker** | Apache Kafka (partitioned by camera_id) |
| **Stream Processing** | Apache Spark Structured Streaming |
| **Database** | PostgreSQL dengan Star Schema |
| **Visualisasi** | Grafana Dashboard |
| **State Management** | Redis dengan Circuit Breaker pattern |
| **Counting Method** | approx_count_distinct(track_id) per window |
| **Window Duration** | 10 seconds dengan 30 seconds watermark |

---

## 3.12 Limitasi Penelitian

1. **Sumber Data**: Penelitian ini menggunakan satu kamera CCTV dari sumber publik
2. **Kelas Kendaraan**: Terbatas pada deteksi mobil dan motor
3. **Hardware**: Dioptimalkan untuk deployment laptop (~8GB RAM)
4. **Kondisi Lingkungan**: Performa dapat terpengaruh oleh pencahayaan dan cuaca
5. **Skala**: Single-node deployment, belum cluster mode
