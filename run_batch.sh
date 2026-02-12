#!/bin/bash

# Helper script to run batch analytics

set -e

echo "📊 Netflix Games Analytics - Batch Processing"
echo "=============================================="

# Check if Spark cluster is running
if ! docker ps | grep -q spark-master; then
    echo "❌ Spark cluster not running!"
    echo "   Start with: docker-compose up -d"
    exit 1
fi

echo "✅ Spark cluster is running"
echo ""

# Install dependencies
echo "📦 Installing dependencies..."
docker exec spark-master pip install --quiet pyarrow pandas

# Copy script
echo "📁 Copying batch analytics script..."
docker cp scripts/batch_analytics.py spark-master:/opt/spark-apps/

echo "✅ Script copied"
echo ""

# Run batch analytics
echo "🎯 Running batch analytics..."
echo "=============================================="
echo ""

docker exec spark-master python /opt/spark-apps/batch_analytics.py "$@"

echo ""
echo "✅ Batch analytics complete!"
echo ""
echo "📊 Check results at: output/analytics/"
echo "   - dau_mau/"
echo "   - retention_cohorts/"
echo "   - player_segments/"
echo "   - level_progression/"
echo "   - weekly_trends/"
echo ""
echo "💡 View in dashboard: streamlit run scripts/real_time_dashboard.py"
