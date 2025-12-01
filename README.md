# 🚦 ANALISIS KEPADATAN LALU LINTAS DI PERSIMPANGAN KOTA MALANG MENGGUNAKAN YOLO

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Python 3.9+](https://img.shields.io/badge/python-3.9+-blue.svg)](https://www.python.org/downloads/)
[![Architecture: Kappa](https://img.shields.io/badge/Architecture-Kappa-orange.svg)](https://www.oreilly.com/radar/questioning-the-lambda-architecture/)
[![YOLOv11](https://img.shields.io/badge/Model-YOLOv11-green.svg)](https://github.com/ultralytics/ultralytics)

> **Sistem Analisis Lalu Lintas Cerdas Berbasis Edge Intelligence & Kappa Architecture**
>
> *Studi Kasus: Persimpangan Kota Malang (Jl. Galunggung)*

---

## 📖 Overview

Proyek ini adalah implementasi sistem analisis lalu lintas *real-time* yang dirancang untuk berjalan pada infrastruktur *edge* dengan sumber daya terbatas (laptop/mini PC). Menggunakan pendekatan **Edge Intelligence**, deteksi objek (YOLOv11) dan pelacakan (ByteTrack) dilakukan langsung pada *ingestion layer*, meminimalkan bandwidth jaringan dan beban pemrosesan terpusat.

Sistem ini dibangun di atas **Kappa Architecture**, memungkinkan pemrosesan *stream* tunggal untuk analitik *real-time* dan historis tanpa duplikasi logika.

### 🌟 Key Features
- **Edge Intelligence**: Deteksi & Tracking (YOLOv11 + ByteTrack) berjalan di *edge*.
- **Stateful Tracking**: Persistensi ID kendaraan menggunakan Redis untuk akurasi tinggi.
- **Kappa Architecture**: Stream processing tunggal menggunakan Apache Spark & Kafka.
- **Efficient Storage**: Data Warehouse berbasis PostgreSQL dengan *Star Schema*.
- **Real-Time Dashboard**: Visualisasi interaktif menggunakan Grafana.
- **Lightweight**: Dioptimalkan untuk berjalan pada RAM < 6GB.

---

## 🏗️ Architecture

Sistem ini terdiri dari 4 layer utama:

```mermaid
graph LR
    A[CCTV/RTSP] -->|Stream| B[Edge Ingestion]
    B -->|YOLOv11 + ByteTrack| B
    B -->|JSON Detections| C[Kafka: traffic.detections]
    C -->|Stream Read| D[Spark Structured Streaming]
    D -->|Micro-batch Aggregation| E[PostgreSQL: Data Warehouse]
    E -->|SQL Query| F[Grafana Dashboard]
    B -.->|State Persistence| G[Redis]
```

| Komponen | Teknologi | Fungsi Utama |
| :--- | :--- | :--- |
| **Ingestion** | Python, OpenCV, YOLOv11 | Mengambil stream, deteksi objek, tracking, line crossing. |
| **Message Broker** | Apache Kafka | Buffer data asinkron antar layanan. |
| **Processing** | Spark Structured Streaming | Agregasi data (Windowing 10 detik), ETL. |
| **Storage** | PostgreSQL | Menyimpan data teragregasi (Fact & Dimension tables). |
| **State Store** | Redis | Menyimpan state tracker untuk mencegah ID switching. |

---

## 🛠️ Tech Stack

- **Language**: Python 3.9+
- **AI/ML**: YOLOv11 (Fine-tuned), ByteTrack
- **Streaming**: Apache Kafka, Spark Structured Streaming
- **Database**: PostgreSQL (Data Warehouse), Redis (State Store)
- **Visualization**: Grafana
- **Infrastructure**: Docker, Docker Compose
- **Package Manager**: `uv` (Ultra-fast Python package installer)

---

## 📋 Prerequisites

### Hardware (Minimum)
- **CPU**: 4 Cores (Intel i5/Ryzen 5)
- **RAM**: 8 GB (Alokasi Docker ~5.5 GB)
- **Storage**: 20 GB Free Space
- **GPU**: Optional (Recommended: NVIDIA GPU dengan CUDA 11.8+)

### Software
- Docker Desktop / Docker Engine (v20.10+)
- Python 3.9+
- Git

---

## 🚀 Quick Start

Kami menggunakan **`uv`** untuk manajemen dependensi yang super cepat (10-100x lebih cepat dari pip).

### 1. Clone Repository
```bash
git clone https://github.com/EgiStr/trafik_jam_psd.git
cd trafik_jam_psd
```

### 2. Automated Setup (Recommended)
Script ini akan menginstal `uv`, setup environment, download model, dan menjalankan container.
```bash
./scripts/quick_start.sh
```

### 3. Manual Setup
Jika ingin menjalankan langkah demi langkah:

**Setup Environment:**
```bash
# Install uv
curl -LsSf https://astral.sh/uv/install.sh | sh

# Create venv & install dependencies
uv venv
source .venv/bin/activate
uv pip install -r requirements.txt
```

**Start Services:**
```bash
docker compose up -d
```

**Download Model:**
```bash
uv run python scripts/download_model.py --model yolov11n.pt
```

---

## ⚙️ Configuration

Konfigurasi kamera terdapat di `config/cameras.yaml`. Anda dapat menambahkan URL RTSP CCTV Anda di sini.

```yaml
cameras:
  - camera_id: "CAM-01"
    camera_name: "Gerbang Utama"
    rtsp_url: "rtsp://admin:pass@192.168.1.10:554/stream"
    line_position: 0.6  # Posisi garis hitung (0.0 - 1.0)
    enabled: true
```

---

## 📊 Results & Discussion (Hasil Penelitian)

Berdasarkan implementasi dan pengujian yang dilakukan (lihat dokumen lengkap di `docs/HASIL_DAN_PEMBAHASAN.md`), berikut adalah ringkasan kinerja sistem:

### 1. Evaluasi Model (YOLOv11 Fine-Tuned)
Model telah dilatih ulang dengan dataset lokal Indonesia (2.500 citra).
- **mAP@50**: **0.95** (Sangat Akurat)
- **Recall**: **0.91** (Minim *False Negatives*)
- **Inference Speed**: **17 ms/frame** (~58 FPS) pada GPU T4.

### 2. Analisis Lalu Lintas (Studi Kasus: Jl. Galunggung)
Data pemantauan 21 Nov - 2 Des 2025 menunjukkan pola karakteristik:
- **Pola Volume**: Membentuk "Box Pattern". Stabil tinggi (57 kendaraan/menit) pada jam 06:00-22:00, turun drastis (7 kendaraan/menit) saat malam.
- **Peak Hours**:
  - Pagi: 06:00 - 09:00 WIB
  - Sore: 16:00 - 19:00 WIB
- **Modal Split**: Didominasi **Sepeda Motor (76.4%)** vs Mobil (23.6%).
- **Level of Service (LoS)**: Mencapai **LoS D** (Padat, kecepatan rendah) pada jam sibuk sore hari dengan V/C Ratio **0.83**.

### 3. Kinerja Sistem
- **Latensi End-to-End**: ~15 detik (Near Real-Time).
- **Efisiensi Data**: Skema bintang PostgreSQL menghemat penyimpanan hingga 90% dibanding menyimpan data mentah.

---

## 📂 Project Structure

```
trafik_jam/
├── config/                 # Konfigurasi (Cameras, Spark)
├── database/               # Skema Database (PostgreSQL)
├── docs/                   # Dokumentasi Proyek
├── grafana/                # Dashboard & Provisioning
├── models/                 # Model YOLOv11
├── scripts/                # Utility Scripts (Setup, Data Gen)
├── src/
│   ├── ingestion/          # Edge Ingestion Service (YOLO+ByteTrack)
│   ├── processing/         # Spark Streaming Jobs
│   └── tracker/            # Tracker Logic
├── tests/                  # Unit Tests
├── docker-compose.yml      # Orkestrasi Container
├── pyproject.toml          # Dependensi Python
└── README.md               # Dokumentasi Utama
```

---

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

---

**Developed for Big Data Analysis Course (PSD)**


---

## 📖 Overview

Proyek ini adalah implementasi sistem analisis lalu lintas *real-time* yang dirancang untuk berjalan pada infrastruktur *edge* dengan sumber daya terbatas (laptop/mini PC). Menggunakan pendekatan **Edge Intelligence**, deteksi objek (YOLOv11) dan pelacakan (ByteTrack) dilakukan langsung pada *ingestion layer*, meminimalkan bandwidth jaringan dan beban pemrosesan terpusat.

Sistem ini dibangun di atas **Kappa Architecture**, memungkinkan pemrosesan *stream* tunggal untuk analitik *real-time* dan historis tanpa duplikasi logika.

### 🌟 Key Features
- **Edge Intelligence**: Deteksi & Tracking (YOLOv11 + ByteTrack) berjalan di *edge*.
- **Stateful Tracking**: Persistensi ID kendaraan menggunakan Redis untuk akurasi tinggi.
- **Kappa Architecture**: Stream processing tunggal menggunakan Apache Spark & Kafka.
- **Efficient Storage**: Data Warehouse berbasis PostgreSQL dengan *Star Schema*.
- **Real-Time Dashboard**: Visualisasi interaktif menggunakan Grafana.
- **Lightweight**: Dioptimalkan untuk berjalan pada RAM < 6GB.

---

## 🏗️ Architecture

Sistem ini terdiri dari 4 layer utama:

```mermaid
graph LR
    A[CCTV/RTSP] -->|Stream| B[Edge Ingestion]
    B -->|YOLOv11 + ByteTrack| B
    B -->|JSON Detections| C[Kafka: traffic.detections]
    C -->|Stream Read| D[Spark Structured Streaming]
    D -->|Micro-batch Aggregation| E[PostgreSQL: Data Warehouse]
    E -->|SQL Query| F[Grafana Dashboard]
    B -.->|State Persistence| G[Redis]
```

| Komponen | Teknologi | Fungsi Utama |
| :--- | :--- | :--- |
| **Ingestion** | Python, OpenCV, YOLOv11 | Mengambil stream, deteksi objek, tracking, line crossing. |
| **Message Broker** | Apache Kafka | Buffer data asinkron antar layanan. |
| **Processing** | Spark Structured Streaming | Agregasi data (Windowing 10 detik), ETL. |
| **Storage** | PostgreSQL | Menyimpan data teragregasi (Fact & Dimension tables). |
| **State Store** | Redis | Menyimpan state tracker untuk mencegah ID switching. |

---

## 🛠️ Tech Stack

- **Language**: Python 3.9+
- **AI/ML**: YOLOv11 (Fine-tuned), ByteTrack
- **Streaming**: Apache Kafka, Spark Structured Streaming
- **Database**: PostgreSQL (Data Warehouse), Redis (State Store)
- **Visualization**: Grafana
- **Infrastructure**: Docker, Docker Compose
- **Package Manager**: `uv` (Ultra-fast Python package installer)

---

## 📋 Prerequisites

### Hardware (Minimum)
- **CPU**: 4 Cores (Intel i5/Ryzen 5)
- **RAM**: 8 GB (Alokasi Docker ~5.5 GB)
- **Storage**: 20 GB Free Space
- **GPU**: Optional (Recommended: NVIDIA GPU dengan CUDA 11.8+)

### Software
- Docker Desktop / Docker Engine (v20.10+)
- Python 3.9+
- Git

---

## 🚀 Quick Start

Kami menggunakan **`uv`** untuk manajemen dependensi yang super cepat (10-100x lebih cepat dari pip).

### 1. Clone Repository
```bash
git clone https://github.com/EgiStr/trafik_jam_psd.git
cd trafik_jam_psd
```

### 2. Automated Setup (Recommended)
Script ini akan menginstal `uv`, setup environment, download model, dan menjalankan container.
```bash
./scripts/quick_start.sh
```

### 3. Manual Setup
Jika ingin menjalankan langkah demi langkah:

**Setup Environment:**
```bash
# Install uv
curl -LsSf https://astral.sh/uv/install.sh | sh

# Create venv & install dependencies
uv venv
source .venv/bin/activate
uv pip install -r requirements.txt
```

**Start Services:**
```bash
docker compose up -d
```

**Download Model:**
```bash
uv run python scripts/download_model.py --model yolov11n.pt
```

---

## ⚙️ Configuration

Konfigurasi kamera terdapat di `config/cameras.yaml`. Anda dapat menambahkan URL RTSP CCTV Anda di sini.

```yaml
cameras:
  - camera_id: "CAM-01"
    camera_name: "Gerbang Utama"
    rtsp_url: "rtsp://admin:pass@192.168.1.10:554/stream"
    line_position: 0.6  # Posisi garis hitung (0.0 - 1.0)
    enabled: true
```

---

## 📊 Results & Discussion (Hasil Penelitian)

Berdasarkan implementasi dan pengujian yang dilakukan (lihat dokumen lengkap di `docs/HASIL_DAN_PEMBAHASAN.md`), berikut adalah ringkasan kinerja sistem:

### 1. Evaluasi Model (YOLOv11 Fine-Tuned)
Model telah dilatih ulang dengan dataset lokal Indonesia (2.500 citra).
- **mAP@50**: **0.95** (Sangat Akurat)
- **Recall**: **0.91** (Minim *False Negatives*)
- **Inference Speed**: **17 ms/frame** (~58 FPS) pada GPU T4.

### 2. Analisis Lalu Lintas (Studi Kasus: Jl. Galunggung)
Data pemantauan 21 Nov - 2 Des 2025 menunjukkan pola karakteristik:
- **Pola Volume**: Membentuk "Box Pattern". Stabil tinggi (57 kendaraan/menit) pada jam 06:00-22:00, turun drastis (7 kendaraan/menit) saat malam.
- **Peak Hours**:
  - Pagi: 06:00 - 09:00 WIB
  - Sore: 16:00 - 19:00 WIB
- **Modal Split**: Didominasi **Sepeda Motor (76.4%)** vs Mobil (23.6%).
- **Level of Service (LoS)**: Mencapai **LoS D** (Padat, kecepatan rendah) pada jam sibuk sore hari dengan V/C Ratio **0.83**.

### 3. Kinerja Sistem
- **Latensi End-to-End**: ~15 detik (Near Real-Time).
- **Efisiensi Data**: Skema bintang PostgreSQL menghemat penyimpanan hingga 90% dibanding menyimpan data mentah.

---

## 📂 Project Structure

```
trafik_jam/
├── config/                 # Konfigurasi (Cameras, Spark)
├── database/               # Skema Database (PostgreSQL)
├── docs/                   # Dokumentasi Proyek
├── grafana/                # Dashboard & Provisioning
├── models/                 # Model YOLOv11
├── scripts/                # Utility Scripts (Setup, Data Gen)
├── src/
│   ├── ingestion/          # Edge Ingestion Service (YOLO+ByteTrack)
│   ├── processing/         # Spark Streaming Jobs
│   └── tracker/            # Tracker Logic
├── tests/                  # Unit Tests
├── docker-compose.yml      # Orkestrasi Container
├── pyproject.toml          # Dependensi Python
└── README.md               # Dokumentasi Utama
```

## 📄 License
This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.
---
**Developed for EGGI SATRIA - DEVA ANJANI K. - NAUFAL F.**