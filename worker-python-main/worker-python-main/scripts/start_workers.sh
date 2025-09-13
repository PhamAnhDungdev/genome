#!/bin/bash

# Start all workers script

PROJECT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$PROJECT_DIR"

echo "=== Starting Python Workers ==="

# Create logs directory if not exists
mkdir -p logs

# Start ETL Worker
echo "Starting ETL Worker..."
cd etl_worker
nohup uv run python etl_worker.py > ../logs/etl_worker.log 2>&1 &
ETL_PID=$!
echo "ETL Worker started with PID: $ETL_PID"
cd ..

# Start Patient Worker
echo "Starting Patient Worker..."
cd patient_worker
nohup uv run python rabbitmq_airflow_worker.py > ../logs/patient_worker.log 2>&1 &
PATIENT_PID=$!
echo "Patient Worker started with PID: $PATIENT_PID"
cd ..

# Check status after a moment
sleep 3

echo "=== Checking worker status ==="
if kill -0 $ETL_PID 2>/dev/null; then
    echo "✅ ETL Worker is running (PID: $ETL_PID)"
else
    echo "❌ ETL Worker failed to start"
    echo "Check logs: tail logs/etl_worker.log"
fi

if kill -0 $PATIENT_PID 2>/dev/null; then
    echo "✅ Patient Worker is running (PID: $PATIENT_PID)"
else
    echo "❌ Patient Worker failed to start"
    echo "Check logs: tail logs/patient_worker.log"
fi

echo ""
echo "Monitor logs:"
echo "  tail -f logs/etl_worker.log"
echo "  tail -f logs/patient_worker.log"
