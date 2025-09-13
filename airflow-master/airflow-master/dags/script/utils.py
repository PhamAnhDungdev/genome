import pika
import os
import clickhouse_connect
from dotenv import load_dotenv
load_dotenv()
RABBITMQ_HOST = os.getenv("AIRFLOW_VAR_RABBITMQ_HOST")
RABBITMQ_PORT = int(os.getenv("AIRFLOW_VAR_RABBITMQ_PORT", "5672"))
RABBITMQ_USER = os.getenv("AIRFLOW_VAR_RABBITMQ_USER")
RABBITMQ_PASSWORD = os.getenv("AIRFLOW_VAR_RABBITMQ_PASSWORD")
MAIN_QUEUE = os.getenv("AIRFLOW_VAR_RABBITMQ_QUEUE_NAME", "s3_metadata_queue")
DLQ_QUEUE = f"{MAIN_QUEUE}_dlq"
PERMANENT_FAILED_QUEUE = f"{MAIN_QUEUE}_permanent_failed"


def get_rabbitmq_connection():
    """Tạo và trả về một RabbitMQ connection."""
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASSWORD)
    parameters = pika.ConnectionParameters(host=RABBITMQ_HOST, port=RABBITMQ_PORT, credentials=credentials)
    return pika.BlockingConnection(parameters)


def get_clickhouse_client():
    """Helper function to get a ClickHouse client."""
    CLICKHOUSE_HOST = os.getenv("AIRFLOW_VAR_CLICKHOUSE_HOST")
    CLICKHOUSE_USER = os.getenv("AIRFLOW_VAR_CLICKHOUSE_USER", "default")
    CLICKHOUSE_PASSWORD = os.getenv("AIRFLOW_VAR_CLICKHOUSE_PASSWORD", "")
    CLICKHOUSE_DB = os.getenv("AIRFLOW_VAR_CLICKHOUSE_DB", "default")
    CLICKHOUSE_ERROR_LOG_TABLE = os.getenv("AIRFLOW_VAR_CLICKHOUSE_ERROR_LOG_TABLE", "etl_error_logs")
    return clickhouse_connect.get_client(
        host=CLICKHOUSE_HOST, user=CLICKHOUSE_USER, password=CLICKHOUSE_PASSWORD, database=CLICKHOUSE_DB
    )