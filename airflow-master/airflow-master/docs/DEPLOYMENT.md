# Hướng dẫn Triển khai CI/CD cho Airflow

## Tổng quan

Hệ thống CI/CD này sẽ tự động triển khai Airflow lên server khi có code mới được push lên branch `master`. Workflow sử dụng GitHub Actions để SSH vào server, cập nhật code và khởi động lại các services.

## Cấu hình GitHub Secrets

Trước khi sử dụng, bạn cần cấu hình các secrets sau trong GitHub repository:

### 1. Truy cập GitHub Secrets

-   Vào repository GitHub của bạn
-   Chọn **Settings** > **Secrets and variables** > **Actions**
-   Click **New repository secret**

### 2. Danh sách Secrets cần cấu hình

| Secret Name         | Mô tả                                     | Ví dụ                                     |
| ------------------- | ----------------------------------------- | ----------------------------------------- |
| `HOST`              | Địa chỉ IP hoặc domain của server         | `192.168.1.100` hoặc `server.example.com` |
| `USERNAME`          | Username để SSH vào server                | `thtn`                                    |
| `SSH_PRIVATE_KEY`   | Private SSH key để kết nối server         | Nội dung file `~/.ssh/id_rsa`             |
| `PORT`              | Port SSH (mặc định 22)                    | `22`                                      |
| `AIRFLOW_PATH`      | Đường dẫn đến thư mục Airflow trên server | `/home/thtn/workspace/airflow`            |
| `REPO_SSH_KEY_PATH` | Đường dẫn đến SSH key để clone repo       | `/home/thtn/.ssh/id_rsa_repo`             |

### 3. Chi tiết cấu hình

#### SSH_PRIVATE_KEY

```bash
# Trên máy local, copy nội dung private key:
cat ~/.ssh/id_rsa

# Paste toàn bộ nội dung (bao gồm header và footer) vào GitHub Secret
```

#### REPO_SSH_KEY_PATH

-   Đây là đường dẫn đến SSH key trên server dùng để clone repository
-   Key này phải được thêm vào GitHub Deploy Keys hoặc có quyền truy cập repository

## Thiết lập SSH Keys

### 1. Tạo SSH Key cho Repository Access

```bash
# Trên server, tạo SSH key riêng cho repository
ssh-keygen -t rsa -b 4096 -C "airflow-deploy" -f ~/.ssh/id_rsa_repo

# Copy public key
cat ~/.ssh/id_rsa_repo.pub
```

### 2. Thêm Public Key vào GitHub

-   Vào **Settings** > **Deploy keys** trong repository
-   Click **Add deploy key**
-   Paste nội dung public key và đặt tên "Airflow Deploy"
-   Check **Allow write access** nếu cần

### 3. Test SSH Connection

```bash
# Test kết nối GitHub
ssh -T git@github.com -i ~/.ssh/id_rsa_repo
```

## Cấu trúc Files

```
.
├── .github/
│   └── workflows/
│       ├── deploy.yml              # GitHub Actions workflow (SSH thủ công)
│       └── deploy-alternative.yml  # Alternative workflow (webfactory/ssh-agent)
├── scripts/
│   └── deploy.sh                  # Script triển khai chi tiết
└── docs/
    └── DEPLOYMENT.md              # Tài liệu này
```

## Lựa chọn Workflow

### 1. deploy.yml (Khuyến nghị)

-   Sử dụng SSH thủ công với built-in OpenSSH
-   Không phụ thuộc vào third-party actions
-   Kiểm soát hoàn toàn quá trình SSH
-   Có verification step để kiểm tra deployment

### 2. deploy-alternative.yml

-   Sử dụng `webfactory/ssh-agent` action
-   Đơn giản hơn trong cấu hình
-   Phụ thuộc vào third-party action
-   Mặc định chỉ chạy manual trigger

## Workflow Hoạt động

1. **Trigger**: Khi code được push lên branch `master`
2. **SSH Connection**: GitHub Actions SSH vào server
3. **Setup SSH Agent**: Cấu hình SSH key để clone repository
4. **Update Code**: Pull code mới nhất từ GitHub
5. **Stop Processes**: Dừng tất cả Airflow processes đang chạy
6. **Install Dependencies**: Cập nhật dependencies với `uv sync`
7. **Start Airflow**: Khởi động Airflow standalone mode
8. **Health Check**: Kiểm tra service đã chạy thành công

## Sử dụng Script Standalone

Bạn cũng có thể chạy script triển khai trực tiếp trên server:

```bash
# Cấp quyền executable
chmod +x scripts/deploy.sh

# Chạy với default config
./scripts/deploy.sh

# Hoặc với custom config
AIRFLOW_PATH="/custom/path" REPO_SSH_KEY_PATH="/custom/key" ./scripts/deploy.sh
```

## Monitoring và Troubleshooting

### 1. Kiểm tra GitHub Actions

-   Vào tab **Actions** trong repository để xem log deployment
-   Nếu có lỗi, check log chi tiết từng step

### 2. Kiểm tra Processes trên Server

```bash
# Xem các process Airflow đang chạy
ps aux | grep airflow

# Xem log Airflow
tail -f ~/workspace/airflow/airflow.log

# Xem deployment log
tail -f /tmp/airflow_deploy.log
```

### 3. Các lỗi thường gặp

#### SSH Connection Failed

-   Kiểm tra `HOST`, `USERNAME`, `SSH_PRIVATE_KEY` trong secrets
-   Đảm bảo server cho phép SSH connection
-   Kiểm tra firewall và port

#### Repository Access Denied

-   Kiểm tra `REPO_SSH_KEY_PATH` trên server
-   Đảm bảo public key đã được thêm vào GitHub Deploy Keys
-   Test SSH connection với GitHub

#### Airflow Start Failed

-   Kiểm tra dependencies đã được cài đặt đúng
-   Xem log chi tiết trong `airflow.log`
-   Đảm bảo port 8080 không bị conflict

## Rollback

Nếu deployment gặp vấn đề, bạn có thể rollback:

```bash
cd /home/thtn/workspace/airflow

# Xem các backup branch
git branch | grep backup-

# Rollback về version trước
git checkout backup-YYYYMMDD-HHMMSS

# Restart Airflow
./scripts/deploy.sh
```

## Bảo mật

1. **SSH Keys**: Sử dụng SSH keys riêng biệt cho deployment
2. **Permissions**: Đảm bảo SSH key có quyền tối thiểu cần thiết
3. **Secrets**: Không commit SSH keys hoặc passwords vào repository
4. **Network**: Cấu hình firewall chỉ cho phép SSH từ GitHub Actions IPs

## Cấu hình nâng cao

### 1. Multi-environment Deployment

Có thể mở rộng để support nhiều môi trường (staging, production):

```yaml
# Trong workflow
strategy:
    matrix:
        environment: [staging, production]
env:
    HOST: ${{ secrets[format('{0}_HOST', matrix.environment)] }}
```

### 2. Blue-Green Deployment

Triển khai zero-downtime bằng cách chạy 2 instances:

```bash
# Start new instance on different port
# Switch traffic when ready
# Stop old instance
```

### 3. Health Check Advanced

```bash
# Custom health check cho DAGs
airflow dags list
airflow tasks test example_dag task_id execution_date
```
