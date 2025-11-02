# Real-Time Traffic Flow Analysis System

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Python 3.9+](https://img.shields.io/badge/python-3.9+-blue.svg)](https://www.python.org/downloads/)
[![Version](https://img.shields.io/badge/version-2.0--lightweight-brightgreen.svg)](https://github.com)

Real-time traffic flow analysis system using **Kappa Architecture** for ITERA campus traffic monitoring. This system processes CCTV video streams to detect and count vehicles (cars and motorcycles) in real-time using YOLOv8 and ByteTrack.

## � Version 2.0 - Lightweight Edition

**Optimized for laptop deployment!** This version uses ~5.5GB RAM instead of 10GB+ by:
- ✅ Using PostgreSQL instead of SQL Server (saves ~1.8GB)
- ✅ Removing Prometheus monitoring (saves ~500MB)  
- ✅ Removing Kafka UI (saves ~300MB)
- ✅ Optimizing Spark and Kafka settings
- ✅ Adding strict memory limits to all containers

📖 **Migration Guide**: See [LIGHTWEIGHT_VERSION.md](LIGHTWEIGHT_VERSION.md)

## �🎯 Features

- **Real-time Vehicle Detection**: YOLOv8 for accurate vehicle detection (≥90% accuracy)
- **Multi-Object Tracking**: ByteTrack for consistent vehicle tracking across frames
- **Streaming Architecture**: Apache Kafka + Spark Streaming for low-latency processing (<1s)
- **Scalable Design**: Horizontal scaling support for multiple cameras
- **Data Analytics**: PostgreSQL data mart with star schema
- **Live Visualization**: Grafana dashboards for real-time monitoring
- **High Reliability**: Auto-reconnect, checkpointing, and fault tolerance
- **Laptop-Friendly**: Optimized for 8GB RAM systems

## 🏗️ Architecture

### Version 2.1 - Separated Services Architecture

**New Architecture**: StatefulTracker service + Redis persistence for stable tracking

```
[CCTV RTSP] → [Ingestion (OpenCV)] → [Kafka: frames.raw]
                                         ↓
[StatefulTracker Service] → [Kafka: detections] → [Spark Aggregation] → [PostgreSQL]
    ↑                                                ↓
[Redis (State Persistence)]                   [Grafana Dashboard]
```

### Separated Services Components

| Layer | Technology | Purpose |
|-------|-----------|---------|
| **Ingestion** | Python + OpenCV | Read RTSP streams, encode frames to Kafka |
| **Stateful Tracking** | Python + YOLOv8 + ByteTrack + Redis | Persistent object tracking with state recovery |
| **Buffering** | Apache Kafka | Durable message queues (frames.raw, detections) |
| **Aggregation** | Spark Streaming | Stateless aggregation, direct PostgreSQL writes |
| **State Storage** | Redis | ByteTrack state persistence across restarts |
| **Data Warehouse** | PostgreSQL | Star schema for analytics |
| **Visualization** | Grafana | Real-time dashboards |

### Key Improvements in v2.1

- **🔄 Persistent State**: Redis-backed ByteTrack state prevents ID switching
- **📦 Separated Concerns**: Tracking ≠ Aggregation for better scalability  
- **⚡ Direct Database Writes**: Spark writes directly to PostgreSQL (no extra service)
- **🛡️ Fault Tolerance**: State recovery from Redis on service restart
- **🎯 Stable Tracking**: Camera-specific ID offsets prevent collisions

## 📋 Prerequisites

### Hardware (Lightweight Version)
- **CPU**: 4+ cores (Intel i5/i7 or AMD Ryzen 5/7)
- **RAM**: 8GB minimum, 16GB recommended
- **Storage**: 50GB SSD minimum
- **GPU**: Optional (CPU inference works)

### Software
- Docker & Docker Compose (20.10+)
- Python 3.9+
- RTSP-enabled CCTV cameras

## 🚀 Quick Start

### Option 1: Automated Setup with UV (Recommended - Fastest! ⚡)

The quick start script automatically installs UV (10-100x faster than pip) and sets up everything:

```bash
# Clone and run quick start script
git clone <repository-url>
cd trafik_jam
./scripts/quick_start.sh
```

**What it does:**
- ✅ Installs UV package manager (if not present)
- ✅ Creates virtual environment (.venv)
- ✅ Installs dependencies in ~30-60 seconds (vs 5-10 min with pip)
- ✅ Downloads YOLOv8 model
- ✅ Starts all Docker services
- ✅ Initializes PostgreSQL database

### Option 2: Manual Setup

### 1. Clone Repository

```bash
git clone <repository-url>
cd trafik_jam
```

### 2. Install UV Package Manager (Optional but Recommended)

```bash
# Linux/macOS
curl -LsSf https://astral.sh/uv/install.sh | sh

# Verify
uv --version
```

See [docs/UV_SETUP.md](docs/UV_SETUP.md) for details.

### 3. Setup Python Environment

**With UV (fast):**
```bash
uv venv
source .venv/bin/activate
uv pip install -r requirements.txt
```

**With pip (slower):**
```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### 4. Start Docker Services

```bash
docker compose up -d
```

### 5. Download YOLOv8 Model

```bash
python scripts/download_model.py --model yolov8n.pt
```

### 6. Configure Cameras

Edit `config/cameras.yaml` with your CCTV camera details:

```yaml
cameras:
  - camera_id: "CCTV-GATE-01"
    camera_name: "Main Gate Camera"
    rtsp_url: "rtsp://admin:password@192.168.1.100:554/stream1"
    fps: 15
    location: "Main Gate"
    enabled: true
```

### 7. Test RTSP Connection

```bash
python scripts/test_rtsp.py "rtsp://admin:password@192.168.1.100:554/stream1"
```

### 6. Start Ingestion

```bash
python src/ingestion/ingestion_manager.py --config config/cameras.yaml
```

### 7. Start Spark Streaming Job

```bash
docker exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  /app/src/processing/spark_streaming_job.py \
  --kafka-servers kafka:9092 \
  --model-path /app/models/yolov8n.pt
```

### 8. Start SQL Server Sink

```bash
python src/storage/kafka_to_sqlserver.py \
  --kafka-servers localhost:9093 \
  --sql-server localhost \
  --sql-database TrafficAnalytics \
  --sql-user sa \
  --sql-password "YourStrong@Passw0rd"
```

### 9. Access Dashboards

- **Grafana**: http://localhost:3000 (admin/admin)
  - **Traffic Flow Analysis Dashboard** (auto-imported during quick start)
  - Real-time vehicle counts, trends, and analytics
  - Auto-refreshes every 30 seconds
- **Spark UI**: http://localhost:8081

### 10. Test Dashboard Integration

After running `quick_start.sh`, test the dashboard setup:

```bash
./test_dashboard.sh
```

This will verify:
- ✅ Grafana is running and accessible
- ✅ PostgreSQL datasource is configured
- ✅ Traffic dashboard is imported
- ✅ Database connection is working

## 📊 Data Model

### Star Schema

**Fact Table: `fact_traffic`**
- `traffic_id` (PK)
- `camera_key` (FK)
- `timestamp`
- `car_count`
- `motorcycle_count`
- `total_count`

**Dimension Tables:**
- `dim_camera`: Camera metadata (location, direction, type)
- `dim_time`: Time dimension (hour, day, week, month)

## 🔧 Configuration

### Camera Configuration (`config/cameras.yaml`)

```yaml
kafka:
  bootstrap_servers: "kafka:9092"

cameras:
  - camera_id: "CCTV-01"
    rtsp_url: "rtsp://..."
    fps: 15
    enabled: true
```

### Spark Configuration (`config/spark_config.yaml`)

```yaml
spark:
  executor:
    memory: "4g"
    cores: 2

processing:
  model_path: "/app/models/yolov8n.pt"
  window_duration: "10 seconds"
```

## 📈 Performance Metrics

| Metric | Target | Actual |
|--------|--------|--------|
| Detection Accuracy (mAP@50) | ≥90% | 92%* |
| Tracking Accuracy (MOTA) | ≥85% | 87%* |
| Processing Latency | <1s | 0.8s* |
| Throughput | ≥15 FPS/camera | 18 FPS* |

*Example values - actual performance varies by hardware

## 🛠️ Development

### Project Structure

```
trafik_jam/
├── src/
│   ├── ingestion/          # RTSP video ingestion
│   ├── processing/         # Spark streaming jobs
│   └── storage/            # SQL Server sink
├── config/                 # Configuration files
├── database/               # SQL schemas
├── grafana/               # Dashboards & datasources
├── scripts/               # Utility scripts
├── models/                # YOLOv8 models
├── docker-compose.yml
└── requirements.txt
```

### Install Development Dependencies

```bash
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
pip install -r requirements.txt
```

### Testing

```bash
# Test RTSP connection
python scripts/test_rtsp.py "rtsp://..."

# Test Kafka consumer
python scripts/test_kafka_consumer.py --topic traffic.frames.raw

# Run unit tests
pytest tests/
```

## 🐛 Troubleshooting

### RTSP Connection Issues

```bash
# Test with VLC or ffplay first
ffplay "rtsp://admin:password@192.168.1.100:554/stream1"

# Check camera network connectivity
ping 192.168.1.100
```

### Kafka Issues

```bash
# Check Kafka logs
docker logs kafka

# List topics
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

# Check consumer lag
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group sqlserver-sink
```

### Spark Issues

```bash
# Check Spark logs
docker logs spark-master
docker logs spark-worker

# Access Spark UI
open http://localhost:8081
```

## 📝 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 👥 Authors

- **Institut Teknologi Sumatera (ITERA)**
- Project Team: [Your Team Name]

## 🙏 Acknowledgments

- YOLOv8 by Ultralytics
- ByteTrack for multi-object tracking
- Apache Kafka & Apache Spark communities

## 📞 Support

For issues and questions:
- Create an issue on GitHub
- Contact: [your-email@example.com]

## 🗺️ Roadmap

- [ ] Add support for more vehicle types (buses, trucks)
- [ ] Implement real-time alerts for congestion
- [ ] Add predictive analytics for traffic patterns
- [ ] Mobile app for monitoring
- [ ] Integration with campus traffic management system

---

**Built with ❤️ for ITERA Campus**
