from airflow.decorators import dag, task
from airflow.models.param import Param
from datetime import datetime, timedelta, timezone
import boto3
import os
import clickhouse_connect
import logging
from airflow.utils.email import send_email
from script.utils import get_clickhouse_client
import traceback
import json

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.exceptions import AirflowException

# =============================================================================
#  ĐỊNH NGHĨA CÁC BIẾN MÔI TRƯỜNG/HẰNG SỐ
# =============================================================================

def log_dwh_update_failure_callback(context):
    """
    Hàm callback này được gọi khi một task trong DAG thất bại (sau khi đã retry hết).
    Nó ghi lại thông tin chi tiết về lỗi vào bảng etl_error_logs trong ClickHouse.
    """
    dag_id = context['dag'].dag_id
    task_id = context['task_instance'].task_id
    run_id = context['run_id']
    
    # Lấy exception chi tiết nếu có
    exception = context.get('exception')
    error_message = str(exception) if exception else "Unknown error"
    stack_trace = traceback.format_exc() if exception else "N/A"

    # Lấy các tham số đầu vào của DAG Run
    params = context['dag_run'].conf if context['dag_run'] and context['dag_run'].conf else {}
    labcode = params.get('labcode', 'N/A')
    barcode = params.get('barcode', 'N/A')
    timestamp_str = params.get('timestamp', 'N/A')
    
    # Cố gắng parse timestamp nếu có để lưu vào DB
    message_timestamp = None
    if timestamp_str and timestamp_str != 'N/A':
        try:
            message_timestamp = datetime.fromisoformat(timestamp_str.replace("Z", "+00:00"))
        except ValueError:
            pass # Bỏ qua nếu không parse được, giữ là None

    log_data = {
        "log_timestamp": datetime.now(),
        "dag_id": dag_id,
        "task_id": task_id,
        "run_id": run_id,
        "labcode": labcode,
        "barcode": barcode,
        "message_timestamp": message_timestamp,
        "error_message": error_message,
        "raw_input_params": json.dumps(params), # Lưu toàn bộ params gốc dưới dạng JSON string
        "stack_trace": stack_trace
    }

    try:
        CLICKHOUSE_ERROR_LOG_TABLE = os.getenv("AIRFLOW_VAR_CLICKHOUSE_ERROR_LOG_TABLE", "etl_error_logs")

        client = get_clickhouse_client()
        client.insert(CLICKHOUSE_ERROR_LOG_TABLE, [log_data])
        logger.error(f"Logged DWH update failure for {labcode}-{barcode} to {CLICKHOUSE_ERROR_LOG_TABLE}.")
    except Exception as db_error:
        # Nếu ngay cả việc ghi log lỗi cũng thất bại, đây là lỗi nghiêm trọng hơn
        logger.critical(f"CRITICAL: Failed to log DWH update failure for {labcode}-{barcode} to ClickHouse. DB Error: {db_error}", exc_info=True)
        # Tại đây, bạn có thể cân nhắc gửi email/Slack khẩn cấp hơn nữa
        """Gửi email/slack thông báo khi task thất bại."""
        subject = f"Airflow Task Failed: {context['task_instance_key_str']}"
        html_content = f"""
        <h3>Task Failed</h3>
        <p><b>DAG:</b> {context['dag'].dag_id}</p>
        <p><b>Task:</b> {context['task_instance'].task_id}</p>
        <p><b>Execution Time:</b> {context['ts']}</p>
        <p><b>Log URL:</b> {context['task_instance'].log_url}</p>
        <p>Check the logs for more details.</p>
        """
        # Cấu hình email trong airflow.cfg
        send_email(to='vonhatnam1212@gmail.com', subject=subject, html_content=html_content)
        
        
default_args = {
    'owner': 'namvn',
    'retries': 1,
    'retry_delay': timedelta(minutes=2), # Thời gian chờ giữa các lần thử lại
    'on_failure_callback': log_dwh_update_failure_callback # Callback khi DAG thất bại
}

logger = logging.getLogger(__name__)


@dag(
    dag_id='dag2_process_specific_job_with_dwh_comparison',
    default_args=default_args,
    schedule=None,  # Chỉ chạy khi được kích hoạt thủ công hoặc qua API
    start_date=datetime(2025, 7, 28),
    catchup=False,
    tags=['api-triggered', 'dwh-comparison', 'clickhouse'],
    # Định nghĩa các tham số mà DAG sẽ nhận khi được kích hoạt
    params={
        "input_json_data": Param(
            type="object",
            title="Dữ liệu JSON đầu vào của Bệnh nhân",
            description="Toàn bộ cấu trúc dữ liệu JSON chứa thông tin bệnh nhân và hồ sơ y tế.",
        ),
    }
)
def process_specific_job_with_dwh_comparison_dag():
    """
    DAG xử lý job cụ thể với các cơ chế xử lý lỗi mạnh mẽ:
    - Validate input chặt chẽ.
    - Xử lý lỗi kết nối và lỗi file S3.
    - Sử dụng UPDATE nguyên tử để tránh race condition.
    - Ghi log lỗi chi tiết vào ClickHouse error log table.
    """
    
    @task
    def extract_data(**kwargs) -> dict:
        """
        Trích xuất dữ liệu JSON thô từ `params['input_json_data']`.
        """
        print("Đang trích xuất dữ liệu JSON thô từ DAG Params...")
        
        # Lấy dữ liệu từ kwargs['params']
        # 'input_json_data' là tên của Param mà chúng ta đã định nghĩa ở trên
        raw_data = kwargs['params']['input_json_data']["data"]

        if not raw_data:
            raise AirflowException("Không tìm thấy dữ liệu JSON trong params['input_json_data'].")
        
        return raw_data
    
    @task.short_circuit
    def compare_with_dwh(data):
        """
        Validate các tham số đầu vào và so sánh timestamp với dữ liệu hiện có trong DWH.
        Trả về `True` nếu cần xử lý tiếp, `False` để dừng DAG (short-circuit).
        """
        labcode = data.get("labcode")
        barcode = data.get("barcode")
        file_url = data.get("resultPath")
        new_timestamp_str = data.get("etlCompletedAt")

        # 1. Validate tham số đầu vào chặt chẽ
        errors = []
        if not labcode: errors.append("Labcode is missing.")
        if not barcode: errors.append("Barcode is missing.")
        if not file_url: errors.append("URL is missing.")
        elif not file_url.startswith("s3://"): errors.append("URL must start with 's3://'.")
        if not new_timestamp_str: errors.append("Timestamp is missing.")

        if errors:
            error_msg = f"Input validation failed: {', '.join(errors)}. Received parameters: {json.dumps(data)}"
            logger.error(error_msg)
            # Dừng DAG và đánh dấu lỗi để kích hoạt on_failure_callback
            raise ValueError(error_msg) # ValueError sẽ được Airflow bắt và chuyển thành TaskFailedBoundary

        # 2. Chuyển đổi và validate định dạng timestamp
        try:
            new_timestamp = datetime.fromisoformat(new_timestamp_str.replace("Z", "+00:00"))
            new_timestamp = new_timestamp.astimezone(timezone.utc)
        except ValueError:
            error_msg = f"Invalid timestamp format: '{new_timestamp_str}'. Please use ISO 8601 (e.g., 2025-07-28T10:00:00Z)."
            logger.error(error_msg)
            raise ValueError(error_msg) # Dừng DAG

        logger.info(f"Received job for Labcode={labcode}, Barcode={barcode}, Timestamp={new_timestamp}.")

        # 3. So sánh với DWH
        try:
            client = get_clickhouse_client()
            query = f"""
                SELECT ftr.DateReceived
                FROM FactGeneticTestResult AS ftr
                INNER JOIN DimLab AS dl ON ftr.LabKey = dl.LabKey
                WHERE dl.LabCode = '{labcode}' AND dl.Barcode = '{barcode}'
                ORDER BY ftr.DateReceived DESC LIMIT 1
            """
            result = client.query(query)

            if not result.result_rows:
                logger.info("No existing record found for this Labcode/Barcode. Proceeding with update (will insert if schema allows, or update if matched by other keys).")
                return True

            existing_timestamp_raw = result.result_rows[0][0]
            existing_timestamp = None

            # Xử lý existing_timestamp để đảm bảo nó cũng là UTC-aware
            if isinstance(existing_timestamp_raw, str):
                # Nếu client ClickHouse trả về chuỗi (ví dụ: "2025-08-02 08:47:41")
                # Chuyển đổi chuỗi thành đối tượng datetime naive trước
                existing_timestamp = datetime.strptime(existing_timestamp_raw, "%Y-%m-%d %H:%M:%S")
                # Quan trọng: Gán múi giờ UTC cho nó. Giả định cột DateReceived trong ClickHouse
                # hoặc đã lưu trữ UTC, hoặc chúng ta cần coi nó là UTC cho mục đích so sánh.
                existing_timestamp = existing_timestamp.replace(tzinfo=timezone.utc)
            elif isinstance(existing_timestamp_raw, datetime):
                # Nếu client ClickHouse đã trả về đối tượng datetime
                existing_timestamp = existing_timestamp_raw
                if existing_timestamp.tzinfo is None:
                    # Nếu đối tượng datetime này là naive, gán UTC cho nó
                    existing_timestamp = existing_timestamp.replace(tzinfo=timezone.utc)
                else:
                    # Nếu nó đã là aware (ví dụ: từ DateTime('UTC') trong ClickHouse),
                    # đảm bảo nó được chuyển đổi sang UTC để so sánh nhất quán
                    existing_timestamp = existing_timestamp.astimezone(timezone.utc)
            else:
                error_msg = f"Unexpected type for existing_timestamp: {type(existing_timestamp_raw)}. Expected string or datetime."
                logger.error(error_msg)
                raise TypeError(error_msg) # Dừng DAG nếu kiểu dữ liệu không mong muốn

            logger.info(f"Found existing record with DateReceived (UTC): {existing_timestamp} for {labcode}-{barcode} in result {result}.")

            # Bây giờ cả new_timestamp và existing_timestamp đều là đối tượng UTC-aware datetime và có thể so sánh được
            if existing_timestamp and existing_timestamp >= new_timestamp:
                logger.info(f"Skipping processing. Input timestamp ({new_timestamp}) is not newer than existing one ({existing_timestamp}).")
                return False # Dữ liệu cũ hoặc bằng, dừng DAG (short-circuit)

            logger.info(f"Input timestamp ({new_timestamp}) is newer than existing ({existing_timestamp}). Proceeding with update.")
            return data
        except Exception as e:
            error_msg = f"Error connecting to or querying ClickHouse in validate_and_compare: {e}"
            logger.error(error_msg, exc_info=True)
            raise ConnectionError(error_msg) # Lỗi kết nối/query DB sẽ được Airflow retry

    
    @task(
        retries=600, # Số lần thử lại (ví dụ: 60 lần)
        retry_delay=timedelta(seconds=30), # Khoảng thời gian giữa các lần thử lại (10 giây)
                                           # => tổng thời gian chờ tối đa là 60 * 10 = 600 giây (10 phút)
        # soft_fail=False # Đặt thành True nếu bạn muốn task bị bỏ qua thay vì lỗi khi hết retries
    )
    def check_postgres_metadata_status(params_from_upstream):
        """
        Kiểm tra trường status_metadata trong PostgreSQL.
        Sẽ thử lại cho đến khi status_metadata là TRUE hoặc hết thời gian chờ.
        """
        labcode = params_from_upstream.get("labcode")
        barcode = params_from_upstream.get("barcode")

        # Khởi tạo PostgresHook để tương tác với PostgreSQL
        # Đảm bảo kết nối 'postgres_default' đã được cấu hình trong Airflow UI
        pg_hook = PostgresHook(postgres_conn_id='postgres_default')

        # Truy vấn SQL để kiểm tra status_metadata
        # THAY THẾ 'your_postgres_table' bằng tên bảng PostgreSQL thực tế của bạn
        # Đảm bảo 'status_metadata' là tên cột và kiểu dữ liệu đúng (TRUE cho boolean)
        sql_query = f"""
            SELECT
                bls.*,
                lls.*
            FROM
                public.lab_sessions AS bls
            JOIN
                public.labcode_lab_sessions AS lls
            ON
                bls.id = lls.lab_session_id
            WHERE
                bls.metadata_status = TRUE
                AND lls.labcode = '{labcode}';
        """
        logger.info(f"Checking PostgreSQL for status_metadata: {sql_query}")

        try:
            # Thực thi truy vấn và lấy kết quả đầu tiên (số lượng bản ghi khớp)
            result = pg_hook.get_first(sql_query)

            # Nếu có ít nhất một bản ghi khớp (tức là status_metadata = TRUE)
            if result and result[0] > 0:
                logger.info(f"PostgreSQL metadata status is TRUE for Labcode={labcode}, Barcode={barcode}. Proceeding.")
                return params_from_upstream # Truyền params gốc xuống các task tiếp theo
            else:
                # Nếu điều kiện chưa được đáp ứng, raise exception để Airflow retry task
                error_msg = f"PostgreSQL metadata status not TRUE for Labcode={labcode}, Barcode={barcode}. Retrying..."
                logger.warning(error_msg)
                raise AirflowException(error_msg)

        except Exception as e:
            # Bắt các lỗi kết nối hoặc truy vấn khác
            logger.error(f"Error checking PostgreSQL metadata status: {e}", exc_info=True)
            raise # Re-raise exception để Airflow xử lý việc thử lại hoặc đánh dấu thất bại

    # @task
    # def download_from_s3(**context):
    #     """Tải file từ S3 dựa trên URL từ params."""
    #     params = context["params"]
    #     file_url = params["url"]
        
    #     s3 = boto3.client("s3")
    #     s3_parts = file_url.replace("s3://", "").split("/", 1)
    #     bucket, key = s3_parts[0], s3_parts[1]
        
    #     logger.info(f"Downloading file from S3: bucket={bucket}, key={key}")
    #     obj = s3.get_object(Bucket=bucket, Key=key)
    #     file_data = obj['Body'].read().decode("utf-8")

    #     # Trả về tất cả dữ liệu cần thiết cho task tiếp theo
    #     return {
    #         "file_data": file_data,
    #         **params
    #     }

    @task
    def update_clickhouse(enriched_data):
        """
        Cập nhật dữ liệu vào ClickHouse.
        Sử dụng UPDATE nguyên tử và bao bọc trong try-except để bắt lỗi chi tiết.
        """
        client = get_clickhouse_client()
        labcode = enriched_data.get("labcode")
        barcode = enriched_data.get("barcode")
        result_etl_path = enriched_data.get("resultPath")
        new_timestamp = datetime.fromisoformat(enriched_data.get("etlCompletedAt").replace("Z", "+00:00"))
        new_timestamp = new_timestamp.astimezone(timezone.utc)
        fastq_1 = enriched_data.get("fastqR1Path")
        fastq_2 = enriched_data.get("fastqR2Path")

        try:
            # BƯỚC 1: Lấy TestRunKey từ các bảng DimLab và FactGeneticTestResult
            # Lưu ý: Sửa lại join condition cho DimLab nếu LabKey là đúng
            # Trong query ban đầu của bạn, bạn dùng dl.Barcode, không phải dl.LabKey.
            # Tôi sẽ giữ dl.Barcode như bạn đã viết, nhưng bạn nên kiểm tra lại schema của mình.
            select_testrunkey_query = """
                SELECT dtr.TestRunKey
                FROM DimTestRun AS dtr
                INNER JOIN FactGeneticTestResult AS ftr ON dtr.TestRunKey = ftr.TestRunKey
                INNER JOIN DimLab AS dl ON ftr.LabKey = dl.LabKey -- Sửa lại đây nếu bạn muốn join bằng LabKey
                WHERE dl.LabCode = %(labcode)s AND dl.Barcode = %(barcode)s
                AND ftr.DateReceived < %(date_received)s -- Thêm điều kiện này để nhất quán với logic short-circuit và chỉ cập nhật dữ liệu cũ hơn
                ORDER BY ftr.DateReceived DESC LIMIT 1
            """
            # (hoặc bạn có thể không cần ORDER BY LIMIT 1 ở đây nếu bạn muốn cập nhật tất cả các TestRunKey phù hợp)

            result = client.query(select_testrunkey_query, parameters={
                "labcode": labcode,
                "barcode": barcode,
                "date_received": new_timestamp # Sử dụng new_timestamp để lọc các bản ghi cũ hơn
            })

            test_run_keys_to_update = [row[0] for row in result.result_set]
            logger.info(f"test_run_keys_to_update {test_run_keys_to_update}")
            if not test_run_keys_to_update:
                logger.info(f"No TestRunKeys found for Labcode={labcode}, Barcode={barcode} with DateReceived older than {new_timestamp}. No update needed.")
                # Quan trọng: Nếu không tìm thấy TestRunKey nào để cập nhật, không cần làm gì nữa.
                # Điều này cũng xử lý trường hợp không có bản ghi nào để chèn (nếu bạn muốn chèn thay vì cập nhật).
                return

            # BƯỚC 2: Thực hiện UPDATE bằng danh sách TestRunKey đã lấy được
            # ClickHouse UPDATE statement
            update_query = """
                ALTER TABLE DimTestRun
                UPDATE
                    EHR_url        = {ehr_url:String},
                    result_etl_url = {etl_url:String}
                WHERE TestRunKey IN {test_run_keys:Array(UInt64)}
            """
            # Lưu ý: ClickHouse `ALTER TABLE UPDATE` với `IN` clause cần một mảng giá trị.
            # clickhouse_connect driver sẽ tự động chuyển đổi Python list/tuple sang ClickHouse array.

            client.command(update_query, parameters={
                "ehr_url": result_etl_path,
                "etl_url": result_etl_path,
                "fastQ1": fastq_1,
                "fastQ2": fastq_2,
                "test_run_keys": test_run_keys_to_update # Truyền danh sách các TestRunKey
            })

            logger.info(f"Attempted atomic update for Labcode={labcode}, Barcode={barcode}. Updated {len(test_run_keys_to_update)} records. Check ClickHouse system.mutations for status.")

        except clickhouse_connect.driver.exceptions.ClickHouseError as che:
            error_msg = f"ClickHouse-specific error during update for {labcode}-{barcode}: {che}"
            logger.error(error_msg, exc_info=True)
            raise

        except Exception as e:
            error_msg = f"An unexpected error occurred during ClickHouse update for {labcode}-{barcode}: {e}"
            logger.error(error_msg, exc_info=True)
            raise
        
        
    extract_data_dag =extract_data()
    # Định nghĩa luồng xử lý
    should_process = compare_with_dwh(extract_data_dag)
    # enriched_data = download_from_s3()
    check_postgres_metadata_status_task = check_postgres_metadata_status(should_process)
    update_task = update_clickhouse(check_postgres_metadata_status_task)

    # should_process >> enriched_data >> update_task
    should_process >> check_postgres_metadata_status_task >> update_task

dag_instance_api_triggered = process_specific_job_with_dwh_comparison_dag()