#!/bin/bash
# Dashboard Import and Comparison Script
# Updates Grafana dashboard to the new professional version

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

echo -e "${BLUE}╔════════════════════════════════════════════════════════════╗${NC}"
echo -e "${BLUE}║  Professional Traffic Analytics Dashboard Importer        ║${NC}"
echo -e "${BLUE}╚════════════════════════════════════════════════════════════╝${NC}"
echo ""

# Check if Grafana is running
echo -e "${BLUE}[1/5] Checking Grafana status...${NC}"
if curl -s http://localhost:3000/api/health > /dev/null 2>&1; then
    echo -e "${GREEN}✓ Grafana is running${NC}"
else
    echo -e "${RED}✗ Grafana is not accessible at http://localhost:3000${NC}"
    echo -e "${YELLOW}Please start Grafana with: docker-compose up -d grafana${NC}"
    exit 1
fi

# Check if PostgreSQL datasource exists
echo -e "\n${BLUE}[2/5] Checking PostgreSQL datasource...${NC}"
DATASOURCE_CHECK=$(curl -s -u admin:admin http://localhost:3000/api/datasources/name/PostgreSQL 2>&1 || echo "not found")
if echo "$DATASOURCE_CHECK" | grep -q "\"id\""; then
    echo -e "${GREEN}✓ PostgreSQL datasource found${NC}"
else
    echo -e "${YELLOW}⚠ PostgreSQL datasource not found. Creating...${NC}"
    curl -s -X POST http://admin:admin@localhost:3000/api/datasources \
      -H "Content-Type: application/json" \
      -d '{
        "name": "PostgreSQL",
        "type": "postgres",
        "url": "postgres:5432",
        "database": "traffic_analytics",
        "user": "traffic_user",
        "secureJsonData": {
          "password": "traffic_pass"
        },
        "jsonData": {
          "sslmode": "disable",
          "postgresVersion": 1500,
          "timescaledb": false
        },
        "isDefault": true
      }' > /dev/null
    echo -e "${GREEN}✓ PostgreSQL datasource created${NC}"
fi

# Backup old dashboard (if exists)
echo -e "\n${BLUE}[3/5] Backing up existing dashboard...${NC}"
OLD_DASHBOARD=$(curl -s -u admin:admin 'http://localhost:3000/api/search?query=Traffic' 2>&1 || echo "[]")
if echo "$OLD_DASHBOARD" | grep -q "\"uid\""; then
    TIMESTAMP=$(date +%Y%m%d_%H%M%S)
    echo "$OLD_DASHBOARD" > "grafana/dashboards/backup_${TIMESTAMP}.json"
    echo -e "${GREEN}✓ Backup saved to grafana/dashboards/backup_${TIMESTAMP}.json${NC}"
else
    echo -e "${YELLOW}ℹ No existing dashboard to backup${NC}"
fi

# Import new professional dashboard
echo -e "\n${BLUE}[4/5] Importing professional dashboard...${NC}"
if [ ! -f "grafana/dashboards/traffic_dashboard_v2_professional.json" ]; then
    echo -e "${RED}✗ Dashboard file not found: grafana/dashboards/traffic_dashboard_v2_professional.json${NC}"
    exit 1
fi

IMPORT_RESULT=$(curl -s -X POST http://admin:admin@localhost:3000/api/dashboards/import \
  -H "Content-Type: application/json" \
  -d @grafana/dashboards/traffic_dashboard_v2_professional.json)

if echo "$IMPORT_RESULT" | grep -q "\"importedUrl\""; then
    DASHBOARD_URL=$(echo "$IMPORT_RESULT" | grep -o '"importedUrl":"[^"]*"' | cut -d'"' -f4)
    echo -e "${GREEN}✓ Dashboard imported successfully!${NC}"
    echo -e "${GREEN}  URL: http://localhost:3000${DASHBOARD_URL}${NC}"
else
    echo -e "${RED}✗ Dashboard import failed${NC}"
    echo -e "${YELLOW}Error details:${NC}"
    echo "$IMPORT_RESULT" | jq '.' 2>/dev/null || echo "$IMPORT_RESULT"
    exit 1
fi

# Verify data availability
echo -e "\n${BLUE}[5/5] Verifying data availability...${NC}"
DATA_CHECK=$(docker exec -it postgres psql -U traffic_user -d traffic_analytics \
  -t -c "SELECT COUNT(*) FROM fact_traffic WHERE timestamp >= NOW() - INTERVAL '1 hour';" 2>&1 | tr -d '[:space:]')

if [ "$DATA_CHECK" -gt 0 ] 2>/dev/null; then
    echo -e "${GREEN}✓ Data available: $DATA_CHECK records in the last hour${NC}"
else
    echo -e "${YELLOW}⚠ No recent data found (last hour)${NC}"
    echo -e "${YELLOW}  Make sure ingestion and processing services are running${NC}"
    echo -e "${YELLOW}  Start services with: ./scripts/quick_start.sh${NC}"
fi

# Summary
echo -e "\n${BLUE}╔════════════════════════════════════════════════════════════╗${NC}"
echo -e "${BLUE}║  Dashboard Import Complete!                                ║${NC}"
echo -e "${BLUE}╚════════════════════════════════════════════════════════════╝${NC}"
echo ""
echo -e "${GREEN}✓ Professional dashboard is now active${NC}"
echo -e "${GREEN}✓ Access it at: http://localhost:3000/d/traffic-analytics-pro-v2${NC}"
echo ""
echo -e "${YELLOW}What's New in V2:${NC}"
echo -e "  • 📊 Hierarchical layout with 6 logical sections"
echo -e "  • 🎨 Professional color scheme with clear thresholds"
echo -e "  • 📈 Advanced analytics (week-over-week, growth indicators)"
echo -e "  • 🔥 Peak hours heatmap for pattern detection"
echo -e "  • 🎯 KPI panels for operational monitoring"
echo -e "  • ⚡ Live activity feed for system health"
echo -e "  • 📊 Comparative analysis (today vs yesterday)"
echo -e "  • 🏆 Camera performance matrix with detailed metrics"
echo ""
echo -e "${BLUE}Next Steps:${NC}"
echo -e "  1. Open dashboard in browser: http://localhost:3000"
echo -e "  2. Review the design guide: docs/DASHBOARD_DESIGN_GUIDE.md"
echo -e "  3. Customize thresholds based on your needs"
echo -e "  4. Set up alerts for critical conditions"
echo ""
echo -e "${GREEN}Enjoy your new professional dashboard! 🚀${NC}"
