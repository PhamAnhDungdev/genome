# GitHub Actions CI/CD Setup

## GitHub Secrets Configuration

Bạn cần cấu hình các secrets sau trong GitHub repository (Settings > Secrets and variables > Actions):

### Required Secrets:

1. **SSH_PRIVATE_KEY**: Private SSH key để kết nối đến server

    - Tạo SSH key pair trên local machine: `ssh-keygen -t rsa -b 4096 -C "github-actions"`
    - Copy nội dung file private key (thường là `~/.ssh/id_rsa`)

2. **SERVER_HOST**: IP address hoặc hostname của server

    - Ví dụ: `192.168.1.100` hoặc `yourserver.com`

3. **SSH_USER**: Username để SSH vào server

    - Ví dụ: `ubuntu`, `root`, `deploy`

4. **DEPLOY_PATH**: Đường dẫn đến thư mục project trên server

    - Ví dụ: `/home/ubuntu/worker-python` hoặc `/opt/workers`

5. **SERVER_SSH_KEY_PATH**: Đường dẫn đến SSH key trên server để git pull
    - Ví dụ: `/home/ubuntu/.ssh/id_rsa`

## Server Setup

### 1. Chuẩn bị thư mục trên server:

```bash
# Tạo thư mục project
mkdir -p /path/to/your/project
cd /path/to/your/project

# Clone repository
git clone git@github.com:your-username/your-repo.git .

# Tạo thư mục logs
mkdir -p logs

# Tạo file .env cho mỗi worker
touch etl_worker/.env
touch patient_worker/.env
```

### 2. Cấu hình SSH keys:

```bash
# Tạo SSH key cho git operations (nếu chưa có)
ssh-keygen -t rsa -b 4096 -C "server-git-deploy"

# Add public key vào GitHub repository (Settings > Deploy keys)
cat ~/.ssh/id_rsa.pub
```

### 3. Cài đặt uv (Python package manager):

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
source $HOME/.cargo/env
```

### 4. Cấu hình file .env:

**etl_worker/.env:**

```env
RABBITMQ_HOST=your_rabbitmq_host
RABBITMQ_PORT=5672
RABBITMQ_USER=your_user
RABBITMQ_PASSWORD=your_password
RABBITMQ_VHOST=/
RABBITMQ_QUEUE=pharmacy_dw
RABBITMQ_ROUTING_KEY=pharmacy_patient_info
RABBITMQ_EXCHANGE_NAME=pharmacy_data_exchange

AIRFLOW_API_URL=http://your_airflow_host:8080/api/v1
AIRFLOW_DAG_ID=pharmacy_patient_info_etl
AIRFLOW_API_USER=airflow
AIRFLOW_API_PASSWORD=your_airflow_password
```

**patient_worker/.env:**

```env
# Same configuration as above
RABBITMQ_HOST=your_rabbitmq_host
RABBITMQ_PORT=5672
# ... (copy từ etl_worker/.env)
```

## Deployment Process

1. **Push code lên master branch**: Workflow sẽ tự động trigger
2. **Manual trigger**: Vào Actions tab trong GitHub và chạy workflow thủ công
3. **Monitor logs**: Xem logs trong GitHub Actions để theo dõi quá trình deploy

## Monitoring

### Kiểm tra trạng thái workers trên server:

```bash
# Kiểm tra ETL Worker
pgrep -f "etl_worker/etl_worker.py"

# Kiểm tra Patient Worker
pgrep -f "patient_worker/rabbitmq_airflow_worker.py"

# Xem logs
tail -f logs/etl_worker.log
tail -f logs/patient_worker.log
```

### Restart thủ công (nếu cần):

```bash
# Stop workers
pkill -f "etl_worker/etl_worker.py"
pkill -f "patient_worker/rabbitmq_airflow_worker.py"

# Start workers
cd etl_worker && nohup uv run python etl_worker.py > ../logs/etl_worker.log 2>&1 &
cd patient_worker && nohup uv run python rabbitmq_airflow_worker.py > ../logs/patient_worker.log 2>&1 &
```

## Troubleshooting

1. **SSH connection failed**: Kiểm tra SSH_PRIVATE_KEY và server access
2. **Git pull failed**: Kiểm tra SSH key setup trên server và GitHub deploy keys
3. **Workers failed to start**: Kiểm tra .env files và dependencies
4. **Permission denied**: Đảm bảo user có quyền write vào thư mục project và logs

## Security Notes

-   Không commit file .env vào git
-   Sử dụng SSH keys thay vì passwords
-   Rotate SSH keys định kỳ
-   Monitor server access logs
