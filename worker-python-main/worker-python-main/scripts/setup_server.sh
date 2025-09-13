#!/bin/bash

# Script to setup server for the first time
# Run this script on the server before first deployment

set -e

echo "=== Server Setup for Python Workers ==="

# Get current directory (should be project root)
PROJECT_DIR=$(pwd)
echo "Project directory: $PROJECT_DIR"

# Create logs directory
echo "Creating logs directory..."
mkdir -p logs

# Create .env template files
echo "Creating .env template files..."

# ETL Worker .env template
cat > etl_worker/.env.template << 'EOF'
# RabbitMQ Configuration
RABBITMQ_HOST=localhost
RABBITMQ_PORT=5672
RABBITMQ_USER=guest
RABBITMQ_PASSWORD=guest
RABBITMQ_VHOST=/
RABBITMQ_QUEUE=pharmacy_dw
RABBITMQ_ROUTING_KEY=pharmacy_patient_info
RABBITMQ_EXCHANGE_NAME=pharmacy_data_exchange

# Airflow Configuration
AIRFLOW_API_URL=http://localhost:8080/api/v1
AIRFLOW_DAG_ID=pharmacy_patient_info_etl
AIRFLOW_API_USER=airflow
AIRFLOW_API_PASSWORD=airflow
EOF

# Patient Worker .env template
cp etl_worker/.env.template patient_worker/.env.template

# Create actual .env files if they don't exist
if [ ! -f etl_worker/.env ]; then
    echo "Creating etl_worker/.env from template..."
    cp etl_worker/.env.template etl_worker/.env
    echo "⚠️  Please edit etl_worker/.env with your actual configuration"
fi

if [ ! -f patient_worker/.env ]; then
    echo "Creating patient_worker/.env from template..."
    cp patient_worker/.env.template patient_worker/.env
    echo "⚠️  Please edit patient_worker/.env with your actual configuration"
fi

# Install uv if not present
if ! command -v uv &> /dev/null; then
    echo "Installing uv..."
    curl -LsSf https://astral.sh/uv/install.sh | sh
    source $HOME/.cargo/env
    echo "✅ uv installed successfully"
else
    echo "✅ uv is already installed"
fi

# Install dependencies
echo "Installing project dependencies..."
uv sync

# Create systemd service files (optional)
echo "Creating systemd service templates..."
mkdir -p systemd

cat > systemd/etl-worker.service << EOF
[Unit]
Description=ETL Worker Service
After=network.target
Wants=network.target

[Service]
Type=simple
User=$USER
WorkingDirectory=$PROJECT_DIR/etl_worker
Environment=PATH=$HOME/.cargo/bin:/usr/local/bin:/usr/bin:/bin
ExecStart=$HOME/.cargo/bin/uv run python etl_worker.py
Restart=always
RestartSec=10
StandardOutput=append:$PROJECT_DIR/logs/etl_worker.log
StandardError=append:$PROJECT_DIR/logs/etl_worker.log

[Install]
WantedBy=multi-user.target
EOF

cat > systemd/patient-worker.service << EOF
[Unit]
Description=Patient Worker Service
After=network.target
Wants=network.target

[Service]
Type=simple
User=$USER
WorkingDirectory=$PROJECT_DIR/patient_worker
Environment=PATH=$HOME/.cargo/bin:/usr/local/bin:/usr/bin:/bin
ExecStart=$HOME/.cargo/bin/uv run python rabbitmq_airflow_worker.py
Restart=always
RestartSec=10
StandardOutput=append:$PROJECT_DIR/logs/patient_worker.log
StandardError=append:$PROJECT_DIR/logs/patient_worker.log

[Install]
WantedBy=multi-user.target
EOF

echo ""
echo "=== Setup completed! ==="
echo ""
echo "Next steps:"
echo "1. Edit .env files with your actual configuration:"
echo "   - etl_worker/.env"
echo "   - patient_worker/.env"
echo ""
echo "2. (Optional) Install systemd services:"
echo "   sudo cp systemd/*.service /etc/systemd/system/"
echo "   sudo systemctl daemon-reload"
echo "   sudo systemctl enable etl-worker patient-worker"
echo ""
echo "3. Test workers manually:"
echo "   cd etl_worker && uv run python etl_worker.py"
echo "   cd patient_worker && uv run python rabbitmq_airflow_worker.py"
echo ""
echo "4. Setup GitHub deploy key:"
echo "   ssh-keygen -t rsa -b 4096 -C 'github-deploy'"
echo "   cat ~/.ssh/id_rsa.pub  # Add this to GitHub repository Deploy Keys"
echo ""
