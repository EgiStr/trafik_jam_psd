# Deployment Guide

## Production Deployment Checklist

### 1. Infrastructure Setup

- [ ] Provision servers with adequate resources
  - Kafka: 8GB RAM, 4 cores, 500GB SSD
  - Spark: 16GB RAM, 8 cores, GPU recommended
  - SQL Server: 16GB RAM, 4 cores, 1TB SSD
  - Grafana: 4GB RAM, 2 cores

- [ ] Configure network security
  - Firewall rules for ports: 9092 (Kafka), 7077 (Spark), 1433 (SQL Server), 3000 (Grafana)
  - VPN or private network for RTSP streams
  - SSL/TLS for external connections

### 2. Security Hardening

- [ ] Change default passwords
  - SQL Server SA password
  - Grafana admin password
  - RTSP camera credentials

- [ ] Enable Kafka authentication (SASL/SCRAM)
- [ ] Configure SQL Server authentication mode
- [ ] Setup firewall rules
- [ ] Enable audit logging

### 3. Kafka Configuration

```bash
# Create production Kafka cluster (3+ brokers)
# Replication factor = 3
docker exec kafka kafka-topics --create \
  --bootstrap-server kafka:9092 \
  --topic traffic.frames.raw \
  --partitions 9 \
  --replication-factor 3
```

### 4. Spark Configuration

```yaml
# config/spark_config_prod.yaml
spark:
  master: "spark://spark-master:7077"
  executor:
    memory: "8g"
    cores: 4
    instances: 3
  driver:
    memory: "4g"
```

### 5. Database Optimization

```sql
-- Enable compression
ALTER DATABASE TrafficAnalytics SET PAGE_COMPRESS = ON;

-- Create partitions for fact table (monthly)
CREATE PARTITION FUNCTION pf_monthly (DATETIME)
AS RANGE RIGHT FOR VALUES 
  ('2025-01-01', '2025-02-01', '2025-03-01', ...);

-- Add indexes
CREATE NONCLUSTERED INDEX idx_traffic_composite
ON fact_traffic(camera_key, timestamp)
INCLUDE (car_count, motorcycle_count);
```

### 6. Monitoring Setup

- [ ] Configure Prometheus alerts
- [ ] Setup Grafana email notifications
- [ ] Enable application logging (ELK stack)
- [ ] Configure health checks

### 7. Backup Strategy

```bash
# Automated SQL Server backups
docker exec sqlserver /opt/mssql-tools/bin/sqlcmd -Q \
  "BACKUP DATABASE TrafficAnalytics TO DISK='/backup/traffic_$(date +%Y%m%d).bak'"

# Kafka topic backup (MirrorMaker 2)
# Configure replication to secondary cluster
```

### 8. Scaling Guidelines

**Horizontal Scaling:**
- Add Kafka brokers: Update partition count
- Add Spark workers: Increase executor instances
- Add cameras: Update cameras.yaml

**Vertical Scaling:**
- Increase executor memory for larger batches
- Add GPUs for faster YOLOv8 inference

### 9. Performance Tuning

**Kafka:**
```properties
# Producer
compression.type=snappy
batch.size=16384
linger.ms=10

# Consumer
fetch.min.bytes=1024
fetch.max.wait.ms=500
```

**Spark:**
```python
spark.conf.set("spark.sql.shuffle.partitions", "200")
spark.conf.set("spark.streaming.kafka.maxRatePerPartition", "1000")
spark.conf.set("spark.executor.memoryOverhead", "1g")
```

### 10. Disaster Recovery

- [ ] Document recovery procedures
- [ ] Test restore from backups monthly
- [ ] Configure Kafka geo-replication
- [ ] Setup failover for critical services

## Deployment Scripts

### Production Startup

```bash
#!/bin/bash
# Start production environment

docker-compose -f docker-compose.yml -f docker-compose.prod.yml up -d

# Wait for services
sleep 60

# Initialize schema
./scripts/setup_production.sh

# Start monitoring
docker-compose -f docker-compose.monitoring.yml up -d
```

### Health Check Script

```bash
#!/bin/bash
# Check system health

echo "Checking Kafka..."
docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092

echo "Checking Spark..."
curl -s http://localhost:8081/json/ | jq '.status'

echo "Checking SQL Server..."
docker exec sqlserver /opt/mssql-tools/bin/sqlcmd -Q "SELECT @@VERSION"

echo "Checking Grafana..."
curl -s http://localhost:3000/api/health
```

## Maintenance

### Daily Tasks
- Monitor Kafka consumer lag
- Check Spark job success rate
- Verify database growth rate

### Weekly Tasks
- Review Grafana alerts
- Analyze performance metrics
- Check disk space

### Monthly Tasks
- Update YOLOv8 model if needed
- Backup configuration files
- Security patches

## Troubleshooting

### High Latency
1. Check Kafka consumer lag
2. Increase Spark executors
3. Optimize YOLOv8 batch size
4. Check network bandwidth

### Memory Issues
1. Tune Spark memory settings
2. Reduce window duration
3. Increase checkpoint interval
4. Monitor garbage collection

### Data Loss
1. Check Kafka replication
2. Verify checkpointing enabled
3. Review backup integrity
4. Check disk space

## Support Contacts

- Infrastructure Team: infra@example.com
- DevOps Team: devops@example.com
- On-call: +62-xxx-xxxx-xxxx
