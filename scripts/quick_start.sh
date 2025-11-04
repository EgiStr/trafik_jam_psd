#!/bin/bash

# ===================================================
# Quick Start Script for Lightweight Version
# Run this script to set up the entire system
# ===================================================

set -e  # Exit on error

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

echo -e "${BLUE}========================================${NC}"
echo -e "${BLUE}Traffic Analysis System - Quick Start${NC}"
echo -e "${BLUE}Lightweight Version for Laptop${NC}"
echo -e "${BLUE}========================================${NC}\n"

# Check Docker
echo -e "${YELLOW}[1/7]${NC} Checking Docker..."
if ! command -v docker &> /dev/null; then
    echo -e "${RED}✗ Docker not found!${NC}"
    echo "Please install Docker: https://docs.docker.com/get-docker/"
    exit 1
fi
echo -e "${GREEN}✓ Docker found: $(docker --version)${NC}"

# Check Docker Compose
echo -e "\n${YELLOW}[2/7]${NC} Checking Docker Compose..."
if docker compose version &> /dev/null; then
    echo -e "${GREEN}✓ Docker Compose found: $(docker compose version)${NC}"
elif command -v docker-compose &> /dev/null; then
    echo -e "${GREEN}✓ Docker Compose found: $(docker-compose --version)${NC}"
    echo -e "${YELLOW}⚠ Using legacy docker-compose command${NC}"
    COMPOSE_CMD="docker-compose"
else
    echo -e "${RED}✗ Docker Compose not found!${NC}"
    exit 1
fi
COMPOSE_CMD=${COMPOSE_CMD:-"docker compose"}

# Check Python
echo -e "\n${YELLOW}[3/7]${NC} Checking Python..."
if ! command -v python3 &> /dev/null; then
    echo -e "${RED}✗ Python 3 not found!${NC}"
    exit 1
fi
PYTHON_VERSION=$(python3 --version | cut -d' ' -f2)
echo -e "${GREEN}✓ Python found: $PYTHON_VERSION${NC}"

# Check UV package manager
echo -e "\n${YELLOW}[4/7]${NC} Checking UV package manager..."
if ! command -v uv &> /dev/null; then
    echo -e "${YELLOW}⚠ UV not found, installing...${NC}"
    curl -LsSf https://astral.sh/uv/install.sh | sh
    export PATH="$HOME/.cargo/bin:$PATH"
    if ! command -v uv &> /dev/null; then
        echo -e "${RED}✗ Failed to install UV${NC}"
        echo "Please install UV manually: https://github.com/astral-sh/uv"
        exit 1
    fi
fi
echo -e "${GREEN}✓ UV found: $(uv --version)${NC}"

# Create virtual environment with UV
echo -e "\n${YELLOW}[5/7]${NC} Setting up Python virtual environment with UV..."
if [ ! -d ".venv" ]; then
    uv venv
    echo -e "${GREEN}✓ Virtual environment created${NC}"
else
    echo -e "${GREEN}✓ Virtual environment already exists${NC}"
fi

# Activate virtual environment
source .venv/bin/activate

# Detect GPU and install appropriate dependencies
echo -e "\n${YELLOW}[6/7]${NC} Detecting GPU and installing dependencies with UV (fast!)..."
if command -v nvidia-smi &> /dev/null; then
    echo -e "${GREEN}✓ NVIDIA GPU detected: $(nvidia-smi --query-gpu=name --format=csv,noheader)${NC}"
    echo -e "${BLUE}Installing with GPU support (CUDA 11.8)...${NC}"
    uv pip install -e ".[dev,gpu]"
else
    echo -e "${YELLOW}⚠ No NVIDIA GPU detected, installing CPU-only version${NC}"
    uv pip install -e ".[dev]"
fi
echo -e "${GREEN}✓ Python dependencies installed${NC}"

# Download YOLOv8 model
echo -e "\n${YELLOW}[7/7]${NC} Downloading YOLOv8 model..."
if [ ! -f "models/yolov8-uin.pt" ]; then
    python scripts/download_model.py
    echo -e "${GREEN}✓ YOLOv8 model downloaded${NC}"
else
    echo -e "${GREEN}✓ YOLOv8 model already exists${NC}"
fi

# Start Docker services
echo -e "\n${YELLOW}[8/8]${NC} Starting Docker services..."
echo "This may take a few minutes on first run..."
$COMPOSE_CMD up -d

# Wait for services to be ready
echo -e "\n${BLUE}Waiting for services to start...${NC}"
sleep 10

# Check service health
echo -e "\n${BLUE}Checking service health...${NC}"
SERVICES=("zookeeper" "kafka" "spark-master" "spark-worker" "postgres" "redis" "grafana")
ALL_RUNNING=true

for service in "${SERVICES[@]}"; do
    if docker ps --format '{{.Names}}' | grep -q "^${service}$"; then
        echo -e "${GREEN}✓${NC} $service is running"
    else
        echo -e "${RED}✗${NC} $service is not running"
        ALL_RUNNING=false
    fi
done

# Check PostgreSQL
echo -e "\n${BLUE}Checking PostgreSQL connection...${NC}"
sleep 5
if docker exec postgres pg_isready -U traffic_user > /dev/null 2>&1; then
    echo -e "${GREEN}✓ PostgreSQL is ready${NC}"
else
    echo -e "${YELLOW}⚠ PostgreSQL is starting...${NC}"
fi

# Create Kafka topics
# echo -e "\n${BLUE}Creating Kafka topics...${NC}"
# sleep 5
# python scripts/create_topics.py --bootstrap-servers localhost:9092
# echo -e "${GREEN}✓ Kafka topics created${NC}"

# Check Grafana and import dashboard
# echo -e "\n${BLUE}Checking Grafana and importing dashboard...${NC}"
# sleep 5
# if curl -s http://localhost:3000/api/health > /dev/null 2>&1; then
#     echo -e "${GREEN}✓ Grafana is ready${NC}"
    
#     # Import dashboard
#     echo -e "${BLUE}Importing traffic dashboard...${NC}"
#     if curl -s -X POST http://admin:admin@localhost:3000/api/dashboards/import \
#          -H "Content-Type: application/json" \
#          -d @grafana/dashboards/traffic_dashboard.json > /dev/null 2>&1; then
#         echo -e "${GREEN}✓ Dashboard imported successfully${NC}"
#     else
#         echo -e "${YELLOW}⚠ Dashboard import may have failed, but Grafana is running${NC}"
#     fi
# else
#     echo -e "${YELLOW}⚠ Grafana is starting...${NC}"
# fi

# Display summary
echo -e "\n${BLUE}========================================${NC}"
echo -e "${GREEN}✓ System setup complete!${NC}"
echo -e "${BLUE}========================================${NC}\n"

echo "🌐 Access the following services:"
echo ""
echo "  • Grafana:         http://localhost:3000"
echo "    Username: admin"
echo "    Password: admin"
echo ""
echo "  • Spark Master UI: http://localhost:8081"
echo ""
echo "  • PostgreSQL:      localhost:5432"
echo "    Database: traffic_analytics"
echo "    User: traffic_user"
echo "    Password: traffic_pass"
echo ""

echo "📊 Resource usage:"
docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}"

echo ""
echo "📝 Next steps:"
echo ""
echo "  1. Configure cameras in config/cameras.yaml"
echo "  2. Start ingestion:"
echo "     echo "🔄 Starting Ingestion Manager..." && nohup uv run python src/ingestion/ingestion_manager.py > /tmp/ingestion.log 2>&1 & echo "✅ Ingestion Manager started" && echo "   📝 Logs: tail -f /tmp/ingestion.log"
echo ""
echo "  3. Start tracker service (ByteTrack with Redis):"
echo "     echo "🔄 Starting Tracker Service with YOLOv11 fine-tuned model..." && nohup uv run python -m src.tracker.tracker_service --kafka-servers localhost:9093 --input-topic traffic.frames.raw --output-topic traffic.detections --redis-host localhost --redis-port 6379 --model-path models/yolov11_finetuned.pt > /tmp/tracker.log 2>&1 & echo "✅ Tracker Service started" && sleep 2"
echo ""
echo "  4. Start Spark aggregation (writes directly to PostgreSQL):"
echo "     pkill -f aggregation_job && sleep 2 && echo "🔄 Restarting Spark Aggregation Job with fixed config..." && nohup uv run python -m src.processing.aggregation_job --kafka-servers localhost:9093 --input-topic traffic.detections > /tmp/aggregation.log 2>&1 & echo "✅ Spark Aggregation Job restarted" && echo "   📝 Logs: tail -f /tmp/aggregation.log""
echo ""
echo "For more details, see docs/GETTING_STARTED.md"
echo ""

if [ "$ALL_RUNNING" = false ]; then
    echo -e "${YELLOW}⚠ Some services failed to start. Check logs with:${NC}"
    echo "   $COMPOSE_CMD logs"
    exit 1
fi
