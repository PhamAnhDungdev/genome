# Python Workers for RabbitMQ and Airflow

This repository contains Python workers that consume messages from RabbitMQ and trigger Airflow DAGs.

## Workers

-   **ETL Worker** (`etl_worker/etl_worker.py`): Handles ETL data processing workflows
-   **Patient Worker** (`patient_worker/rabbitmq_airflow_worker.py`): Processes patient information data

## Quick Start

### Local Development

1. Install dependencies:

    ```bash
    uv sync
    ```

2. Create `.env` files:

    ```bash
    cp etl_worker/.env.template etl_worker/.env
    cp patient_worker/.env.template patient_worker/.env
    # Edit .env files with your configuration
    ```

3. Run workers:

    ```bash
    # ETL Worker
    cd etl_worker && uv run python etl_worker.py

    # Patient Worker
    cd patient_worker && uv run python rabbitmq_airflow_worker.py
    ```

### Production Deployment

This project includes automated CI/CD with GitHub Actions. See [DEPLOYMENT.md](DEPLOYMENT.md) for detailed setup instructions.

#### Quick Deploy Setup:

1. **Server Setup** (first time):

    ```bash
    ./scripts/setup_server.sh
    ```

2. **Configure GitHub Secrets**:

    - `SSH_PRIVATE_KEY`: SSH private key for server access
    - `SERVER_HOST`: Server IP/hostname
    - `SSH_USER`: SSH username
    - `DEPLOY_PATH`: Project path on server
    - `SERVER_SSH_KEY_PATH`: SSH key path on server for git operations

3. **Deploy**: Push to `master` branch or trigger manually in GitHub Actions

## Management Scripts

-   `scripts/setup_server.sh`: Initial server setup
-   `scripts/deploy.sh`: Manual deployment
-   `scripts/start_workers.sh`: Start all workers
-   `scripts/stop_workers.sh`: Stop all workers
-   `scripts/health_check.sh`: Check worker status

## Configuration

Each worker requires a `.env` file with RabbitMQ and Airflow configuration:

```env
# RabbitMQ
RABBITMQ_HOST=localhost
RABBITMQ_PORT=5672
RABBITMQ_USER=guest
RABBITMQ_PASSWORD=guest
RABBITMQ_VHOST=/
RABBITMQ_QUEUE=pharmacy_dw
RABBITMQ_ROUTING_KEY=pharmacy_patient_info
RABBITMQ_EXCHANGE_NAME=pharmacy_data_exchange

# Airflow
AIRFLOW_API_URL=http://localhost:8080/api/v1
AIRFLOW_DAG_ID=pharmacy_patient_info_etl
AIRFLOW_API_USER=airflow
AIRFLOW_API_PASSWORD=airflow
```

## Monitoring

Check worker status:

```bash
./scripts/health_check.sh

# JSON output for integration
./scripts/health_check.sh --json
```

View logs:

```bash
tail -f logs/etl_worker.log
tail -f logs/patient_worker.log
```

## Architecture

```
┌─────────────────┐    ┌──────────────────┐    ┌─────────────────┐
│   RabbitMQ      │───▶│  Python Workers  │───▶│    Airflow      │
│   Messages      │    │                  │    │    DAGs         │
└─────────────────┘    └──────────────────┘    └─────────────────┘
                              │
                              ▼
                       ┌──────────────────┐
                       │      Logs        │
                       │   (monitoring)   │
                       └──────────────────┘
```
