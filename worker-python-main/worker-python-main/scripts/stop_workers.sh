#!/bin/bash

# Stop all workers script

PROJECT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)

echo "=== Stopping Python Workers ==="

# Stop ETL Worker
ETL_PID=$(pgrep -f "etl_worker.py" || true)
if [ ! -z "$ETL_PID" ]; then
    echo "Stopping ETL Worker (PID: $ETL_PID)"
    kill -TERM $ETL_PID
    sleep 5
    if kill -0 $ETL_PID 2>/dev/null; then
        echo "Force killing ETL Worker..."
        kill -KILL $ETL_PID
    fi
    echo "✅ ETL Worker stopped"
else
    echo "ETL Worker not running"
fi

# Stop Patient Worker
PATIENT_PID=$(pgrep -f "rabbitmq_airflow_worker.py" || true)
if [ ! -z "$PATIENT_PID" ]; then
    echo "Stopping Patient Worker (PID: $PATIENT_PID)"
    kill -TERM $PATIENT_PID
    sleep 5
    if kill -0 $PATIENT_PID 2>/dev/null; then
        echo "Force killing Patient Worker..."
        kill -KILL $PATIENT_PID
    fi
    echo "✅ Patient Worker stopped"
else
    echo "Patient Worker not running"
fi

echo "=== All workers stopped ==="
