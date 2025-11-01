# Getting Started Guide

Complete step-by-step guide to set up and run the Real-Time Traffic Flow Analysis System.

## 🚀 Lightweight Version for Laptop

This guide covers the **optimized lightweight version** designed for laptop deployment with reduced resource requirements.

## Table of Contents

1. [Prerequisites](#prerequisites)
2. [Installation](#installation)
3. [Configuration](#configuration)
4. [Running the System](#running-the-system)
5. [Monitoring](#monitoring)
6. [Troubleshooting](#troubleshooting)

---

## Prerequisites

### Hardware Requirements (Lightweight Version)

- **CPU**: 4+ cores (Intel i5/i7 or AMD Ryzen 5/7)
- **RAM**: 8GB minimum, 16GB recommended
- **Storage**: 50GB SSD minimum (100GB recommended)
- **GPU**: Optional (CPU inference works but slower)
- **Network**: Stable connection to CCTV cameras

> **Note**: The lightweight version uses PostgreSQL instead of SQL Server, removes Prometheus monitoring, and optimizes memory usage (~5.5GB total vs 10GB+ in production version).

### Software Requirements

- **Operating System**: Linux (Ubuntu 20.04+), macOS, or Windows with WSL2
- **Docker**: Version 20.10+
- **Docker Compose**: Version 2.0+ (use `docker compose` not `docker-compose`)
- **Python**: Version 3.9+
- **Git**: Latest version

### CCTV Requirements

- RTSP-enabled cameras
- Network accessibility from the server
- Valid credentials (username/password)

---

## Installation

### 1. Clone the Repository

```bash
git clone <repository-url>
cd trafik_jam
```

### 2. Install UV Package Manager (Recommended)

UV is 10-100x faster than pip for installing dependencies.

```bash
# Linux/macOS
curl -LsSf https://astral.sh/uv/install.sh | sh

# Windows PowerShell
powershell -c "irm https://astral.sh/uv/install.ps1 | iex"

# Verify installation
uv --version
```

See [UV_SETUP.md](UV_SETUP.md) for detailed instructions.

### 3. Create Python Virtual Environment

**With UV (recommended - much faster):**
```bash
uv venv
source .venv/bin/activate  # On Windows: .venv\Scripts\activate
```

**With standard Python (slower):**
```bash
python3 -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
```

### 4. Install Python Dependencies

**With UV (10-100x faster):**
```bash
uv pip install -r requirements.txt
```

**With pip (slower):**
```bash
pip install --upgrade pip
pip install -r requirements.txt
```

> 💡 **Tip**: UV typically installs all dependencies in 30-60 seconds vs 5-10 minutes with pip!

### 5. Copy Environment Configuration

```bash
cp .env.example .env
# Edit .env with your actual configuration
nano .env
```

### 6. Run Quick Start (Automated Setup)

```bash
./scripts/quick_start.sh
```

This script will automatically:
- ✓ Check and install UV if needed
- ✓ Create virtual environment
- ✓ Install dependencies (fast with UV!)
- ✓ Download YOLOv8 model
- ✓ Start Docker services (Kafka, Spark, PostgreSQL, Grafana)
- ✓ Create Kafka topics
- ✓ Initialize PostgreSQL database

**Wait for completion** (~2-3 minutes)

---

## Configuration

### Step 1: Download YOLOv8 Model (if not already done)

```bash
python scripts/download_model.py --model yolov8n.pt
```

**Model Selection:**
- `yolov8n.pt` - Fastest, good for testing (recommended to start)
- `yolov8s.pt` - Balanced speed/accuracy (recommended for production)
- `yolov8m.pt` - Higher accuracy, slower

### Step 2: Configure Cameras

Edit `config/cameras.yaml`:

```yaml
kafka:
  bootstrap_servers: "kafka:9092"

cameras:
  - camera_id: "CCTV-GATE-01"
    camera_name: "Main Gate Camera 1"
    rtsp_url: "rtsp://admin:password@192.168.1.100:554/stream1"
    fps: 15
    location: "Main Gate - Entry"
    enabled: true

  # Add more cameras...
```

**Important:** Replace RTSP URLs with your actual camera URLs.

### Step 3: Test Camera Connection

Before starting ingestion, test each camera:

```bash
python scripts/test_rtsp.py "rtsp://admin:password@192.168.1.100:554/stream1"
```

Expected output:
```
✓ Successfully connected to RTSP stream
Stream properties:
  - Resolution: 1920x1080
  - FPS: 30.0
✓ Connection test completed successfully!
```

### Step 4: Verify Services

Check that all Docker services are running:

```bash
docker-compose ps
```

All services should show `Up` status.

---

## Running the System

### Architecture Overview

```
Terminal 1: Ingestion  →  Terminal 2: Spark Job  →  Terminal 3: SQL Sink
     ↓                          ↓                          ↓
   Kafka              →      Processing          →    Database
                                                          ↓
                                                      Grafana
```

### Terminal 1: Start Video Ingestion

```bash
# Activate virtual environment
source venv/bin/activate

# Start ingestion manager
python src/ingestion/ingestion_manager.py --config config/cameras.yaml
```

**Expected output:**
```
INFO - Loaded configuration for 3 cameras
INFO - Started ingestion process for camera: CCTV-GATE-01
INFO - Started ingestion process for camera: CCTV-GATE-02
INFO - All 3 ingestion processes started
```

**Verify:** Check Kafka UI at http://localhost:8080
- Topic `traffic.frames.raw` should show incoming messages

### Terminal 2: Start Spark Streaming Job

```bash
# In a new terminal
docker exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  --executor-memory 4g \
  --driver-memory 2g \
  /app/src/processing/spark_streaming_job.py \
  --kafka-servers kafka:9092 \
  --input-topic traffic.frames.raw \
  --output-topic traffic.counts \
  --model-path /app/models/yolov8n.pt
```

**Expected output:**
```
INFO - Starting Spark Streaming job...
INFO - Connected to Kafka: kafka:9092
INFO - Processing frames with YOLOv8...
```

**Verify:** 
- Spark UI at http://localhost:8081
- Check "Running Applications"
- Topic `traffic.counts` should show results

### Terminal 3: Start SQL Server Sink

```bash
# In a new terminal
source venv/bin/activate

python src/storage/kafka_to_sqlserver.py \
  --kafka-servers localhost:9093 \
  --kafka-topic traffic.counts \
  --sql-server localhost \
  --sql-database TrafficAnalytics \
  --sql-user sa \
  --sql-password "YourStrong@Passw0rd"
```

**Expected output:**
```
INFO - Initialized SQLServerSink for topic: traffic.counts
INFO - Successfully connected to SQL Server
INFO - Starting Kafka consumer...
```

---

## Monitoring

### Access Dashboards

#### 1. Grafana Dashboard (Main Visualization)

**URL:** http://localhost:3000

**Login:**
- Username: `admin`
- Password: `admin`

**Navigate to:**
- Dashboards → Traffic Flow Analysis Dashboard

**You should see:**
- Real-time vehicle counts
- Cars vs Motorcycles pie chart
- 24-hour trend graphs
- Per-camera statistics

#### 2. Kafka UI (Message Monitoring)

**URL:** http://localhost:8080

**Features:**
- View topics and messages
- Monitor consumer lag
- Check partition distribution

#### 3. Spark UI (Job Monitoring)

**URL:** http://localhost:8081

**Features:**
- View running applications
- Check executor status
- Monitor processing latency

#### 4. Prometheus (Metrics)

**URL:** http://localhost:9090

**Sample Queries:**
```
kafka_server_broker_topic_metrics_messages_in_total
spark_driver_jvm_heap_used
```

---

## Verification Checklist

After starting all components, verify:

- [ ] **Ingestion running:** Log shows "Processed XXX frames"
- [ ] **Kafka receiving:** UI shows messages in `traffic.frames.raw`
- [ ] **Spark processing:** UI shows active streaming query
- [ ] **Counts generated:** Kafka UI shows messages in `traffic.counts`
- [ ] **Database populated:** Grafana shows data
- [ ] **Dashboard updating:** Metrics refresh every minute

### Quick Database Check

```bash
docker exec -it sqlserver /opt/mssql-tools/bin/sqlcmd \
  -S localhost -U sa -P "YourStrong@Passw0rd" \
  -d TrafficAnalytics \
  -Q "SELECT TOP 10 * FROM fact_traffic ORDER BY timestamp DESC"
```

---

## Troubleshooting

### Issue 1: Cannot Connect to RTSP

**Symptoms:**
```
ERROR - Failed to open RTSP stream
```

**Solutions:**
1. Test with VLC or ffplay first:
   ```bash
   ffplay "rtsp://admin:password@192.168.1.100:554/stream1"
   ```
2. Check network connectivity:
   ```bash
   ping 192.168.1.100
   ```
3. Verify credentials and RTSP path
4. Check firewall rules (port 554)

### Issue 2: Kafka Connection Refused

**Symptoms:**
```
kafka.errors.NoBrokersAvailable
```

**Solutions:**
1. Check Kafka is running:
   ```bash
   docker-compose ps kafka
   ```
2. Restart Kafka:
   ```bash
   docker-compose restart kafka
   ```
3. Check logs:
   ```bash
   docker logs kafka
   ```

### Issue 3: Spark Job Fails

**Symptoms:**
```
py4j.protocol.Py4JJavaError
```

**Solutions:**
1. Check Spark logs:
   ```bash
   docker logs spark-master
   docker logs spark-worker
   ```
2. Verify model path exists:
   ```bash
   docker exec spark-master ls /app/models/
   ```
3. Check memory settings (may need to reduce if limited RAM)

### Issue 4: SQL Server Connection Failed

**Symptoms:**
```
pyodbc.OperationalError: Connection refused
```

**Solutions:**
1. Wait for SQL Server to start (can take 30-60s)
2. Check status:
   ```bash
   docker logs sqlserver
   ```
3. Test connection:
   ```bash
   docker exec sqlserver /opt/mssql-tools/bin/sqlcmd \
     -S localhost -U sa -P "YourStrong@Passw0rd" -Q "SELECT @@VERSION"
   ```

### Issue 5: No Data in Grafana

**Checklist:**
- [ ] Verify all three services running (ingestion, spark, sink)
- [ ] Check Kafka topics have messages
- [ ] Query database directly (see Quick Database Check above)
- [ ] Refresh Grafana dashboard
- [ ] Check datasource connection in Grafana Settings

### Getting Logs

```bash
# Ingestion logs (if running as service)
docker logs traffic-ingestion

# Kafka logs
docker logs kafka

# Spark logs
docker logs spark-master
docker logs spark-worker

# SQL Server logs
docker logs sqlserver

# Grafana logs
docker logs grafana
```

---

## Stopping the System

### Graceful Shutdown

1. Stop ingestion (Terminal 1): Press `Ctrl+C`
2. Stop Spark job (Terminal 2): Press `Ctrl+C`
3. Stop SQL sink (Terminal 3): Press `Ctrl+C`
4. Stop Docker services:
   ```bash
   docker-compose down
   ```

### Keep Data (Restart Later)

```bash
docker-compose stop
# Later:
docker-compose start
```

### Clean Everything

```bash
docker-compose down -v  # WARNING: Deletes all data!
```

---

## Next Steps

After successful setup:

1. **Fine-tune YOLOv8** with local traffic data for better accuracy
2. **Create alerts** in Grafana for congestion thresholds
3. **Add more cameras** by updating `cameras.yaml`
4. **Optimize performance** based on monitoring metrics
5. **Setup backups** for database (see [DEPLOYMENT.md](DEPLOYMENT.md))

---

## Quick Reference

### Service URLs

| Service | URL | Credentials |
|---------|-----|-------------|
| Grafana | http://localhost:3000 | admin/admin |
| Kafka UI | http://localhost:8080 | - |
| Spark UI | http://localhost:8081 | - |
| Prometheus | http://localhost:9090 | - |

### Important Paths

| Component | Path |
|-----------|------|
| Camera config | `config/cameras.yaml` |
| Spark config | `config/spark_config.yaml` |
| SQL schema | `database/schema.sql` |
| YOLOv8 models | `models/` |

### Key Commands

```bash
# Start all services
./scripts/setup.sh

# Test camera
python scripts/test_rtsp.py "rtsp://..."

# Test Kafka
python scripts/test_kafka_consumer.py --topic traffic.frames.raw

# Download model
python scripts/download_model.py

# Run tests
pytest tests/
```

---

**Need help?** Check [docs/API.md](API.md) for API documentation or [docs/DEPLOYMENT.md](DEPLOYMENT.md) for production deployment.
