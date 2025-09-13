#!/bin/bash

# Manual deployment script
# Use this to deploy manually or for testing

set -e

PROJECT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$PROJECT_DIR"

echo "=== Manual Deployment Script ==="
echo "Project directory: $PROJECT_DIR"

# Pull latest code
echo "=== Pulling latest code ==="
git fetch origin
git reset --hard origin/master
git clean -fd

# Install/update dependencies
echo "=== Installing dependencies ==="
uv sync

# Stop existing workers
echo "=== Stopping existing workers ==="

ETL_PID=$(pgrep -f "etl_worker.py" || true)
if [ ! -z "$ETL_PID" ]; then
    echo "Stopping ETL Worker (PID: $ETL_PID)"
    kill -TERM $ETL_PID
    sleep 5
    if kill -0 $ETL_PID 2>/dev/null; then
        kill -KILL $ETL_PID
    fi
else
    echo "ETL Worker not running"
fi

PATIENT_PID=$(pgrep -f "rabbitmq_airflow_worker.py" || true)
if [ ! -z "$PATIENT_PID" ]; then
    echo "Stopping Patient Worker (PID: $PATIENT_PID)"
    kill -TERM $PATIENT_PID
    sleep 5
    if kill -0 $PATIENT_PID 2>/dev/null; then
        kill -KILL $PATIENT_PID
    fi
else
    echo "Patient Worker not running"
fi

# Start workers
echo "=== Starting workers ==="

# Start ETL Worker
echo "Starting ETL Worker..."
cd etl_worker
nohup uv run python etl_worker.py > ../logs/etl_worker.log 2>&1 &
ETL_NEW_PID=$!
echo "ETL Worker started with PID: $ETL_NEW_PID"
cd ..

# Start Patient Worker
echo "Starting Patient Worker..."
cd patient_worker
nohup uv run python rabbitmq_airflow_worker.py > ../logs/patient_worker.log 2>&1 &
PATIENT_NEW_PID=$!
echo "Patient Worker started with PID: $PATIENT_NEW_PID"
cd ..

# Check status
sleep 3

echo "=== Checking worker status ==="
if kill -0 $ETL_NEW_PID 2>/dev/null; then
    echo "✅ ETL Worker is running (PID: $ETL_NEW_PID)"
else
    echo "❌ ETL Worker failed to start"
    echo "Check logs: tail logs/etl_worker.log"
    exit 1
fi

if kill -0 $PATIENT_NEW_PID 2>/dev/null; then
    echo "✅ Patient Worker is running (PID: $PATIENT_NEW_PID)"
else
    echo "❌ Patient Worker failed to start"
    echo "Check logs: tail logs/patient_worker.log"
    exit 1
fi

echo "=== Deployment completed successfully ==="
echo ""
echo "Monitor logs:"
echo "  tail -f logs/etl_worker.log"
echo "  tail -f logs/patient_worker.log"
echo ""
echo "Check status:"
echo "  ./scripts/health_check.sh"
