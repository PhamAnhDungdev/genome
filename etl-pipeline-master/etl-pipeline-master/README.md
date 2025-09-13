# Sarek Pipeline Service

A REST API service for running the [nf-core/sarek](https://github.com/nf-core/sarek) variant calling pipeline with DeepVariant. This service accepts analysis requests with unique IDs and S3 URLs for input files, processes them through the Sarek pipeline, and saves results to individual folders.

## Features

- REST API for submitting variant calling analyses
- DeepVariant integration for high-quality variant calling
- Support for S3 URLs as input sources
- Individual result folders per analysis ID
- Real-time status tracking
- Background job processing
- Health monitoring endpoints

## Prerequisites

### System Requirements
- Python 3.8+
- Nextflow (≥24.04.2)
- Docker or Singularity/Apptainer
- wget (for downloading S3 files)

### Installation

1. **Install Nextflow:**
   ```bash
   curl -s https://get.nextflow.io | bash
   sudo mv nextflow /usr/local/bin/
   ```

2. **Install Python dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

3. **Verify Docker is running:**
   ```bash
   docker --version
   docker ps
   ```

## Usage

### Starting the Service

1. **Clone and setup the Sarek repository:**
   ```bash
   git clone https://github.com/nf-core/sarek.git
   cd sarek
   ```

2. **Start the service:**
   ```bash
   python sarek_service.py
   ```
   
   The service will start on `http://localhost:8000`

### API Endpoints

#### Health Check
```bash
curl http://localhost:8000/health
```

#### Submit Analysis
```bash
curl -X POST http://localhost:8000/analyze \
  -H "Content-Type: application/json" \
  -d '{
    "analysis_id": "analysis_001",
    "patient_id": "PATIENT_001", 
    "sample_name": "sample_001",
    "sex": "XX",
    "status": 0,
    "lane": "L1",
    "fastq_1_url": "https://raw.githubusercontent.com/nf-core/test-datasets/modules/data/genomics/homo_sapiens/illumina/fastq/test_1.fastq.gz",
    "fastq_2_url": "https://raw.githubusercontent.com/nf-core/test-datasets/modules/data/genomics/homo_sapiens/illumina/fastq/test_2.fastq.gz",
    "genome": "GATK.GRCh38",
    "email": "user@example.com"
  }'
```

#### Check Analysis Status
```bash
curl http://localhost:8000/status/analysis_001
```

#### Get All Analyses
```bash
curl http://localhost:8000/status
```

#### Delete Analysis
```bash
curl -X DELETE http://localhost:8000/analysis/analysis_001
```

### Request Parameters

#### Paired-End Analysis (`/analyze`)

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| analysis_id | string | Yes | Unique identifier for the analysis |
| patient_id | string | Yes | Patient identifier |
| sample_name | string | Yes | Sample identifier |
| sex | string | No | XX or XY (default: XX) |
| status | integer | No | 0=normal, 1=tumor (default: 0) |
| lane | string | No | Lane identifier (default: L1) |
| fastq_1_url | string | Yes | S3 URL for R1 FASTQ file |
| fastq_2_url | string | No | S3 URL for R2 FASTQ file (for paired-end) |
| genome | string | No | Reference genome (default: GATK.GRCh38) |
| email | string | No | Email for notifications |

#### Single FASTQ Analysis (`/analyze-single`)

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| analysis_id | string | Yes | Unique identifier for the analysis |
| patient_id | string | Yes | Patient identifier |
| sample_name | string | Yes | Sample identifier |
| sex | string | No | XX or XY (default: XX) |
| status | integer | No | 0=normal, 1=tumor (default: 0) |
| lane | string | No | Lane identifier (default: L1) |
| fastq_url | string | Yes | S3 URL for single FASTQ file |
| genome | string | No | Reference genome (default: GATK.GRCh38) |
| email | string | No | Email for notifications |

### Response Status Values

- `queued`: Analysis submitted and waiting to start
- `running`: Pipeline is currently executing
- `completed`: Analysis finished successfully
- `failed`: Analysis encountered an error

## Example Usage

### Using the Example Client

1. **Modify the example client:**
   Edit `example_client.py` to use your actual S3 URLs:
   ```python
   analysis_request = {
       "analysis_id": "my_analysis_001",
       "patient_id": "PATIENT_001",
       "sample_name": "sample_001",
       "fastq_1_url": "https://your-bucket.s3.amazonaws.com/sample_R1.fastq.gz",
       "fastq_2_url": "https://your-bucket.s3.amazonaws.com/sample_R2.fastq.gz",
       # ... other parameters
   }
   ```

2. **Run the client:**
   ```bash
   python example_client.py
   ```

### Using curl

```bash
# Submit analysis
curl -X POST http://localhost:8000/analyze \
  -H "Content-Type: application/json" \
  -d @analysis_request.json

# Monitor status
watch -n 30 'curl -s http://localhost:8000/status/analysis_001 | jq'
```

## Output Structure

Results are saved in the `sarek_results/{analysis_id}/` directory:

```
sarek_results/
└── analysis_001/
    ├── variant_calling/
    │   └── deepvariant/
    │       └── sample_001/
    │           ├── sample_001.deepvariant.vcf.gz
    │           ├── sample_001.deepvariant.vcf.gz.tbi
    │           └── sample_001.deepvariant.g.vcf.gz
    ├── reports/
    │   ├── bcftools/
    │   ├── vcftools/
    │   └── multiqc/
    └── pipeline_info/
```

## Configuration

### Environment Variables

You can customize the service using environment variables:

```bash
export NEXTFLOW_PATH="/path/to/nextflow"
export SAREK_WORK_DIR="/custom/work/dir"
export SAREK_OUTPUT_DIR="/custom/output/dir"
```

### Resource Limits

The default resource limits are:
- Max CPUs: 8
- Max Memory: 32GB
- Max Time: 240 hours

Modify these in `sarek_service.py` if needed:

```python
cmd.extend([
    "--max_cpus", "16",
    "--max_memory", "64.GB", 
    "--max_time", "480.h"
])
```

## S3 Integration

### AWS Credentials

Ensure your AWS credentials are configured for S3 access:

```bash
aws configure
# or
export AWS_ACCESS_KEY_ID=your_access_key
export AWS_SECRET_ACCESS_KEY=your_secret_key
```

### Using boto3 (Alternative)

For better S3 integration, you can replace the `wget` download with boto3:

```bash
pip install boto3
```

Then modify the `download_file_from_s3` function in `sarek_service.py`.

## Monitoring and Logging

### Logs

Service logs are printed to stdout. For production, consider:

```bash
python sarek_service.py > sarek_service.log 2>&1 &
```

### Monitoring

Monitor running jobs:
```bash
curl http://localhost:8000/health | jq '.active_jobs'
```

View all job statuses:
```bash
curl http://localhost:8000/status | jq
```

## Production Deployment

### Using systemd

Create `/etc/systemd/system/sarek-service.service`:

```ini
[Unit]
Description=Sarek Pipeline Service
After=network.target

[Service]
Type=simple
User=sarek
WorkingDirectory=/path/to/sarek
ExecStart=/usr/bin/python3 sarek_service.py
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl enable sarek-service
sudo systemctl start sarek-service
```

### Using Docker

```dockerfile
FROM python:3.9-slim

RUN apt-get update && apt-get install -y \
    wget \
    curl \
    default-jre \
    && rm -rf /var/lib/apt/lists/*

# Install Nextflow
RUN curl -s https://get.nextflow.io | bash && \
    mv nextflow /usr/local/bin/

WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY . .
EXPOSE 8000

CMD ["python", "sarek_service.py"]
```

## Troubleshooting

### Common Issues

1. **Nextflow not found:**
   ```bash
   which nextflow
   # If not found, add to PATH or set NEXTFLOW_PATH
   ```

2. **Docker permission denied:**
   ```bash
   sudo usermod -aG docker $USER
   # Log out and back in
   ```

3. **S3 access denied:**
   - Check AWS credentials
   - Verify bucket permissions
   - Test with: `wget "https://your-bucket.s3.amazonaws.com/file.fastq.gz"`

4. **Out of disk space:**
   - Monitor `sarek_work/` directory
   - Clean up old analyses: `DELETE /analysis/{analysis_id}`

### Debug Mode

Run with debug logging:
```python
logging.basicConfig(level=logging.DEBUG)
```

## Future Enhancements

- [ ] Database integration for job persistence
- [ ] RabbitMQ/Redis queue integration
- [ ] Email/webhook notifications
- [ ] Web UI dashboard
- [ ] Authentication and authorization
- [ ] Multi-sample batch processing
- [ ] Pipeline resume functionality
- [ ] Resource usage monitoring

## Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests
5. Submit a pull request

## License

This project is licensed under the MIT License.
