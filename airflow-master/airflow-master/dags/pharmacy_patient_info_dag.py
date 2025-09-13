from __future__ import annotations

import pendulum
import json
import os
import uuid
import hashlib
from datetime import datetime, date, timedelta

from airflow.decorators import dag, task
from airflow.exceptions import AirflowException
from airflow.models.param import Param 
import boto3
from botocore.exceptions import ClientError
from botocore.client import Config
# --- Dữ liệu JSON đầu vào mẫu (được hardcode cho mục đích minh họa) ---
INPUT_JSON_DATA = {
    "pattern": "pharmacy_patient_info",
    "data": {
        "appointment": {
            "id": "bcf74881-f045-4309-8832-5ab3aeb79c85",
            "date": "2025-08-08T19:21:41.821Z"
        },
        "patient": {
            "fullname": "Nguyễn Minh Nhật",
            "ethnicity": "Mnông",
            "marital_status": "Góa bụa",
            "address1": "657 Pasteur Hòa",
            "address2": "Huyện Trung tâm, Hạ Long",
            "phone": "0372325586",
            "gender": "Nam",
            "nation": "Việt Nam",
            "work_address": "Ngân hàng Vietcombank, Huyện Trung tâm, Hạ Long",
            "allergies": "Dị ứng bụi nhà",
            "personal_history": "Tiền sử thiếu máu",
            "family_history": "Chị gái bị tiểu đường thai kỳ",
            "citizen_id": "038070066151",
            "date_of_birth": "1970-03-21"
        },
        "medical_record": {
            "start_at": "2025-08-09T03:01:00.000Z",
            "reason": "Mệt mỏi",
            "current_status": "Tình trạng tương đối ổn định",
            "treatment": "Thuốc giảm đau, chườm nóng vùng đau",
            "diagnoses": "Viêm dạ dày mạn tính",
            "lab_test": [
                {
                    "test_type": "Chẩn đoán hình ảnh",
                    "test_name": "Nội soi dạ dày",
                    "machine": "Sysmex XN-1000",
                    "taken_by": {
                        "id": "ee3996ea-b5a9-4bc1-ab30-22e1956e3c8c",
                        "name": "Hồ Thị Linh"
                    },
                    "notes": "Kết quả phù hợp với tình trạng lâm sàng.",
                    "conclusion": "Cần theo dõi và tái khám.",
                    "file_attachments": [
                        {
                            "filename": "patient1754680901821_CXR_20250808.pdf",
                            "url": "/path/to/ehr/files/patient1754680901821_CXR_20250808.pdf",
                            "file_type": "application/pdf",
                            "file_size": 216974
                        },
                        {
                            "filename": "patient1754680901821_CXR_20250808_image.dcm",
                            "url": "/path/to/ehr/files/patient1754680901821_CXR_20250808_image.dcm",
                            "file_type": "application/dicom",
                            "file_size": 216974
                        }
                    ]
                },
                {
                    "test_type": "Chẩn đoán hình ảnh",
                    "test_name": "Điện tâm đồ",
                    "machine": "Philips CX50",
                    "taken_by": {
                        "id": "0815fcd3-8a28-45fb-9abb-4bb7ea9eaab9",
                        "name": "Bùi Thu Thảo"
                    },
                    "notes": "Mẫu bệnh phẩm đạt yêu cầu.",
                    "conclusion": "Kết quả bình thường.",
                    "file_attachments": [
                        {
                            "filename": "patient1754680901821_CXR_20250808.pdf",
                            "url": "/path/to/ehr/files/patient1754680901821_CXR_20250808.pdf",
                            "file_type": "application/pdf",
                            "file_size": 216974
                        },
                        {
                            "filename": "patient1754680901821_CXR_20250808_image.dcm",
                            "url": "/path/to/ehr/files/patient1754680901821_CXR_20250808_image.dcm",
                            "file_type": "application/dicom",
                            "file_size": 216974
                        }
                    ]
                },
                {
                    "test_type": "Chẩn đoán hình ảnh",
                    "test_name": "MRI cột sống",
                    "machine": "Sysmex XN-1000",
                    "taken_by": {
                        "id": "dbee8ca4-d937-4476-b415-76dd18fc5b65",
                        "name": "Bùi Thu Thảo"
                    },
                    "notes": "Mẫu bệnh phẩm đạt yêu cầu.",
                    "conclusion": "Chỉ số ổn định so với lần trước.",
                    "file_attachments": [
                        {
                            "filename": "patient1754680901821_CXR_20250808.pdf",
                            "url": "/path/to/ehr/files/patient1754680901821_CXR_20250808.pdf",
                            "file_type": "application/pdf",
                            "file_size": 216974
                        },
                        {
                            "filename": "patient1754680901821_CXR_20250808_image.dcm",
                            "url": "/path/to/ehr/files/patient1754680901821_CXR_20250808_image.dcm",
                            "file_type": "application/dicom",
                            "file_size": 216974
                        }
                    ]
                }
            ],
            "prescription": {
                "issuedDate": "2025-08-09T03:49:00.000Z",
                "notes": "Theo dõi triệu chứng, ghi chép nhật ký. Tái khám sau 2 tuần.",
                "medications": [
                    {
                        "name": "Losartan 50mg",
                        "dosage": "1 viên/ngày",
                        "route": "Uống",
                        "frequency": "1 lần/ngày",
                        "duration": "30 ngày",
                        "instruction": "Uống vào cùng một giờ mỗi ngày",
                        "quantity": 30
                    },
                    {
                        "name": "Omeprazole 20mg",
                        "dosage": "1 viên/ngày",
                        "route": "Uống",
                        "frequency": "1 lần/ngày",
                        "duration": "14 ngày",
                        "instruction": "Uống vào buổi sáng trước khi ăn 30 phút",
                        "quantity": 14
                    }
                ]
            },
            "doctor": {
                "id": "03a81de5-35f5-4d50-b344-3e59e85f3110",
                "email": "ppp072003@gmail.com",
                "name": "Bác sĩ ba",
                "phone": "0903456789",
                "address": "789 Đường Trần Hưng Đạo, Đà Nẵng"
            }
        }
    }
}

# --- Cài đặt ClickHouse Client (Hàm trợ giúp) ---
def get_clickhouse_client():
    """Thiết lập và trả về kết nối ClickHouse client."""
    import clickhouse_connect
    from dotenv import load_dotenv

    load_dotenv() # Đảm bảo .env được load cho thông tin kết nối

    CLICKHOUSE_HOST = os.getenv('AIRFLOW_VAR_CLICKHOUSE_HOST', 'host.docker.internal')
    CLICKHOUSE_PORT = int(os.getenv('AIRFLOW_VAR_CLICKHOUSE_PORT', '18123'))
    CLICKHOUSE_USER = os.getenv('AIRFLOW_VAR_CLICKHOUSE_USER', 'default')
    CLICKHOUSE_PASSWORD = os.getenv('AIRFLOW_VAR_CLICKHOUSE_PASSWORD', 'changeme')
    CLICKHOUSE_DATABASE = 'default'
    
    try:
        client = clickhouse_connect.get_client(
            host=CLICKHOUSE_HOST,
            port=CLICKHOUSE_PORT,
            username=CLICKHOUSE_USER,
            password=CLICKHOUSE_PASSWORD,
            database=CLICKHOUSE_DATABASE
        )
        client.ping()
        print(f"✅ Đã kết nối thành công đến ClickHouse tại {CLICKHOUSE_HOST}:{CLICKHOUSE_PORT}/{CLICKHOUSE_DATABASE}")
        return client
    except Exception as e:
        raise AirflowException(f"❌ Không thể kết nối đến ClickHouse: {e}")

# --- Hàm trợ giúp để tạo khóa (Key Generation) ---
def generate_key(input_string: str) -> int:
    """
    Tạo một khóa (UInt64-like) nhất quán từ một chuỗi bằng cách sử dụng hashing.
    Sử dụng SHA256 và lấy 8 bytes đầu tiên (64 bits) để tương thích với UInt64.
    """
    return int(hashlib.sha256(input_string.encode('utf-8')).hexdigest()[:8], 16)

# --- Định nghĩa DAG Airflow ---
@dag(
    dag_id="pharmacy_patient_info_etl",
    start_date=pendulum.datetime(2025, 8, 8, tz="UTC"),
    schedule=None, # DAG này sẽ được trigger thủ công hoặc bởi một sự kiện bên ngoài
    catchup=False,
    tags=["etl", "healthcare", "clickhouse"],
    doc_md="""
    ### DAG ETL thông tin bệnh nhân nhà thuốc
    DAG này xử lý dữ liệu JSON về bệnh nhân và hồ sơ y tế, sau đó tải nó vào kho dữ liệu ClickHouse.
    Nó xử lý SCD Type 2 cho DimPatient dựa trên citizen_id và ngày hẹn.

    **Cách trigger DAG:**
    Khi trigger DAG thủ công, bạn cần cung cấp dữ liệu JSON trong trường "Config" (Cấu hình).
    Ví dụ cấu hình JSON:
    ```json
    {
        "pattern": "pharmacy_patient_info",
        "data": {
            "appointment": {
                "id": "bcf74881-f045-4309-8832-5ab3aeb79c85",
                "date": "2025-08-08T19:21:41.821Z"
            },
            "patient": {
                "fullname": "Nguyễn Minh Nhật",
                "ethnicity": "Mnông",
                "marital_status": "Góa bụa",
                "address1": "657 Pasteur Hòa",
                "address2": "Huyện Trung tâm, Hạ Long",
                "phone": "0372325586",
                "gender": "Nam",
                "nation": "Việt Nam",
                "work_address": "Ngân hàng Vietcombank, Huyện Trung tâm, Hạ Long",
                "allergies": "Dị ứng bụi nhà",
                "personal_history": "Tiền sử thiếu máu",
                "family_history": "Chị gái bị tiểu đường thai kỳ",
                "citizen_id": "038070066151",
                "date_of_birth": "1970-03-21"
            },
            "medical_record": {
                "start_at": "2025-08-09T03:01:00.000Z",
                "reason": "Mệt mỏi",
                "current_status": "Tình trạng tương đối ổn định",
                "treatment": "Thuốc giảm đau, chườm nóng vùng đau",
                "diagnoses": "Viêm dạ dày mạn tính",
                "lab_test": [
                    {
                        "test_type": "Chẩn đoán hình ảnh",
                        "test_name": "Nội soi dạ dày",
                        "machine": "Sysmex XN-1000",
                        "taken_by": {
                            "id": "ee3996ea-b5a9-4bc1-ab30-22e1956e3c8c",
                            "name": "Hồ Thị Linh"
                        },
                        "notes": "Kết quả phù hợp với tình trạng lâm sàng.",
                        "conclusion": "Cần theo dõi và tái khám.",
                        "file_attachments": [
                            {
                                "filename": "patient1754680901821_CXR_20250808.pdf",
                                "url": "/path/to/ehr/files/patient1754680901821_CXR_20250808.pdf",
                                "file_type": "application/pdf",
                                "file_size": 216974
                            },
                            {
                                "filename": "patient1754680901821_CXR_20250808_image.dcm",
                                "url": "/path/to/ehr/files/patient1754680901821_CXR_20250808_image.dcm",
                                "file_type": "application/dicom",
                                "file_size": 216974
                            }
                        ]
                    }
                ],
                "prescription": {
                    "issuedDate": "2025-08-09T03:49:00.000Z",
                    "notes": "Theo dõi triệu chứng, ghi chép nhật ký. Tái khám sau 2 tuần.",
                    "medications": [
                        {
                            "name": "Losartan 50mg",
                            "dosage": "1 viên/ngày",
                            "route": "Uống",
                            "frequency": "1 lần/ngày",
                            "duration": "30 ngày",
                            "instruction": "Uống vào cùng một giờ mỗi ngày",
                            "quantity": 30
                        }
                    ]
                },
                "doctor": {
                    "id": "03a81de5-35f5-4d50-b344-3e59e85f3110",
                    "email": "ppp072003@gmail.com",
                    "name": "Bác sĩ ba",
                    "phone": "0903456789",
                    "address": "789 Đường Trần Hưng Đạo, Đà Nẵng"
                }
            }
        }
    }
    ```
    """,
    params={
        # Định nghĩa một tham số kiểu "object" (dictionary)
        "input_json_data": Param(
            type="object",
            title="Dữ liệu JSON đầu vào của Bệnh nhân",
            description="Toàn bộ cấu trúc dữ liệu JSON chứa thông tin bệnh nhân và hồ sơ y tế.",
            default=INPUT_JSON_DATA,
        ),
    },
)
def pharmacy_patient_info_etl():

    @task
    def extract_data(**kwargs) -> dict:
        """
        Trích xuất dữ liệu JSON thô từ `params['input_json_data']`.
        """
        print("Đang trích xuất dữ liệu JSON thô từ DAG Params...")
        
        # Lấy dữ liệu từ kwargs['params']
        # 'input_json_data' là tên của Param mà chúng ta đã định nghĩa ở trên
        raw_data = kwargs['params']['input_json_data']

        if not raw_data:
            raise AirflowException("Không tìm thấy dữ liệu JSON trong params['input_json_data'].")
        
        # In ra một phần của dữ liệu để xác nhận đã nhận được
        print(f"Đã nhận dữ liệu cho bệnh nhân: {raw_data.get('data', {}).get('patient', {}).get('fullname', 'Không rõ')}")
        
        return raw_data
    
    @task
    def upload_data_input_to_s3(data_payload) :
        """
        Tải nội dung dữ liệu (data_payload['file_content']) lên một bucket S3,
        đặt tên file theo ID (data_payload['data_id']), và trả về payload đã cập nhật
        với URL S3.

        Args:
            data_payload (dict): Một dictionary chứa:
                - 'data_id': ID duy nhất cho tệp tin, dùng làm tên file trên S3.
                - 'file_content': Chuỗi nội dung cần tải lên S3.
                - 'file_type' (tùy chọn): Kiểu MIME của tệp tin, mặc định là 'application/octet-stream'.

        Returns:
            dict: Payload đã được cập nhật, bao gồm 's3_url' nếu tải lên thành công.
                Nếu có lỗi, 's3_url' có thể không tồn tại hoặc có giá trị None.
        """
        print("Bắt đầu xử lý và tải dữ liệu đầu vào lên S3...")

        # Tạo bản sao sâu để tránh sửa đổi dictionary đầu vào trực tiếp nếu nó được truyền bởi tham chiếu
        processed_data_payload = json.loads(json.dumps(data_payload))

        data_id = processed_data_payload["data"]["patient"].get('citizen_id')
        if not data_id:
            print("Lỗi: 'data_id' không được cung cấp trong payload.")
            raise ValueError("Payload phải chứa 'data_id'.")

        # Lấy tên bucket S3 từ biến môi trường Airflow Variable hoặc giá trị mặc định
        s3_bucket_name = "pharmacy-datawarehouse-raw"

        # Cấu hình boto3 client.
        s3_client = boto3.client(
            "s3",
            endpoint_url=os.getenv("MINIO_ENDPOINT_URL", "http://localhost:9000"),
            aws_access_key_id=os.getenv("AIRFLOW_VAR_MINIO_ROOT_USER", "minioadmin"),
            aws_secret_access_key=os.getenv("AIRFLOW_VAR_MINIO_ROOT_PASSWORD", "minioadmin"),
            config=Config(signature_version='s3v4'),
            region_name=os.getenv("MINIO_REGION", "us-east-1")
        )

        # Định nghĩa đường dẫn và tên file trên S3
        # File sẽ có định dạng JSON
        s3_key = f"{data_id}.json"

        # Chuyển đổi toàn bộ dictionary data_payload thành chuỗi JSON
        json_content_string = json.dumps(processed_data_payload, indent=4, ensure_ascii=False)
        
        s3_url = None # Khởi tạo URL S3
        print(s3_bucket_name)
        try:
            # --- Thực hiện Tải lên S3 ---
            s3_client.put_object(
                Bucket=s3_bucket_name,
                Key=s3_key,
                Body=json_content_string.encode('utf-8'), # Nội dung JSON cần được mã hóa thành bytes
                ContentType='application/json' # Đặt kiểu nội dung là JSON
            )
            
            # Tạo URL S3 sau khi tải lên thành công
            s3_url = f"s3://{s3_bucket_name}/{s3_key}"
            
            print(f"✅ Đã tải thành công file JSON với ID '{data_id}' lên S3: {s3_url}")

        except ClientError as e:
            print(f"❌ Lỗi S3 khi tải file JSON với ID '{data_id}': {e}")
            raise
        except Exception as e:
            print(f"❌ Lỗi không mong muốn khi tải file JSON với ID '{data_id}': {e}")
            raise

        # Lưu trữ URL S3 đã tạo vào payload để có thể truyền cho các task tiếp theo qua XCom
        processed_data_payload['s3_url'] = s3_url
        
        print(f"✅ Đã cập nhật payload với URL S3 cho file JSON: {processed_data_payload.get('s3_url')}.")
        return processed_data_payload

    @task
    def process_patient_data(raw_data: dict) -> dict:
        """
        Xử lý thông tin bệnh nhân, xác định xem đó là bệnh nhân mới hay cập nhật,
        và chuẩn bị dữ liệu cho DimPatient (SCD Type 2).
        Trả về một dictionary với chi tiết bệnh nhân và hành động (cập nhật/chèn).
        """
        patient_data = raw_data['data']['patient']
        appointment_date_str = raw_data['data']['appointment']['date']
        # Chuyển đổi sang đối tượng date
        appointment_date = datetime.fromisoformat(appointment_date_str.replace('Z', '+00:00')).date()

        citizen_id = patient_data['citizen_id']
        full_name = patient_data['fullname']
        # Xử lý date_of_birth có thể là NULL
        date_of_birth = datetime.fromisoformat(patient_data['date_of_birth']).date() if patient_data.get('date_of_birth') else None
        gender = patient_data.get('gender')
        address = f"{patient_data.get('address1', '')}, {patient_data.get('address2', '')}".strip(', ')

        client = get_clickhouse_client()
        db_name = os.getenv('CLICKHOUSE_DATABASE', 'default')

        # 1. Kiểm tra xem bệnh nhân có tồn tại không bằng PatientSourceID (citizen_id)
        query = f"""
            SELECT PatientKey, StartDate, IsCurrent
            FROM {db_name}.DimPatient
            WHERE PatientSourceID = '{citizen_id}'
            ORDER BY StartDate DESC
        """
        result = client.query(query).result_rows

        patient_action = {}
        
        if result:
            # Bệnh nhân tồn tại. Kiểm tra bản ghi hiện tại và so sánh ngày.
            # Tìm bản ghi hiện tại (IsCurrent = True)
            current_active_record = next((row for row in result if row[2] is True), None)

            if current_active_record:
                current_patient_key = current_active_record[0]
                current_start_date = current_active_record[1] # Đây là đối tượng date từ ClickHouse

                print(f"Đã tìm thấy bệnh nhân '{citizen_id}'. Ngày bắt đầu của bản ghi hiện tại: {current_start_date}, IsCurrent: {current_active_record[2]}.")
                print(f"Ngày hẹn mới: {appointment_date}.")

                if appointment_date > current_start_date:
                    # Ngày hẹn mới hơn, kích hoạt cập nhật SCD Type 2
                    patient_action['action'] = 'update_and_insert'
                    patient_action['old_record_patient_key'] = current_patient_key
                    # Ngày kết thúc của bản ghi cũ là ngày trước ngày hẹn mới
                    patient_action['old_record_end_date'] = appointment_date - timedelta(days=1)
                    patient_action['new_patient_key'] = current_patient_key # PatientKey không đổi cho cùng một bệnh nhân logic
                    print(f"Ngày hẹn mới hơn được phát hiện. Sẽ cập nhật bản ghi cũ và chèn bản ghi mới cho PatientKey {current_patient_key}.")
                else:
                    # Ngày hẹn cũ hơn hoặc bằng, không cần cập nhật SCD2 cho DimPatient.
                    patient_action['action'] = 'no_change_patient_dim'
                    patient_action['new_patient_key'] = current_patient_key # Sử dụng PatientKey hiện có
                    print(f"Ngày hẹn không mới hơn. Không cần cập nhật SCD2 cho DimPatient. Sử dụng PatientKey {current_patient_key} hiện có.")
            else:
                # Bệnh nhân tồn tại nhưng không có bản ghi 'IsCurrent = True'.
                # Đây là một trường hợp cạnh có thể cần được xử lý tùy thuộc vào quy tắc kinh doanh.
                # Đối với ví dụ này, chúng ta sẽ coi như chèn mới để tạo một bản ghi hiện tại.
                print(f"Cảnh báo: Bệnh nhân '{citizen_id}' tồn tại nhưng không có bản ghi IsCurrent=True. Coi như chèn bản ghi mới.")
                patient_action['action'] = 'insert'
                patient_action['new_patient_key'] = generate_key(citizen_id) # Tạo PatientKey mới nếu muốn versioning theo key
                # Hoặc có thể tái sử dụng PatientKey từ bản ghi gần nhất nếu nó là định danh bệnh nhân logic
                # patient_action['new_patient_key'] = result[0][0] # Sử dụng PatientKey của bản ghi gần nhất
        else:
            # Bệnh nhân không tồn tại, chèn bản ghi mới
            patient_action['action'] = 'insert'
            # Tạo PatientKey mới cho bệnh nhân logic này (phải nhất quán cho cùng một citizen_id)
            patient_action['new_patient_key'] = generate_key(citizen_id)
            print(f"Không tìm thấy bệnh nhân '{citizen_id}'. Sẽ chèn bản ghi mới với PatientKey {patient_action['new_patient_key']}.")

        patient_action['patient_source_id'] = citizen_id
        patient_action['citizen_id'] = citizen_id
        patient_action['full_name'] = full_name
        patient_action['date_of_birth'] = date_of_birth
        patient_action['gender'] = gender
        patient_action['address'] = address
        patient_action['start_date'] = appointment_date
        patient_action['end_date'] = date(9999, 12, 31) # Mặc định cho bản ghi hiện tại
        patient_action['is_current'] = True

        return patient_action
    
    @task
    def process_file_attachments_for_s3(raw_data: dict) -> dict:
        """
        Mô phỏng việc tải xuống các tệp đính kèm và TẢI LÊN S3 thật sự.
        Tổng hợp tất cả các URL S3 đã được tạo và lưu chúng vào raw_data.
        Note: Raw JSON data sẽ được lưu trực tiếp vào DimTestRun.EHR_url.
        """
        print("Đang xử lý các tệp đính kèm và tải lên S3...")

        processed_data = json.loads(json.dumps(raw_data)) # Tạo bản sao sâu
        
        medical_record = processed_data['data']['medical_record']
        lab_tests = medical_record.get('lab_test', [])
        
        s3_bucket_name = os.getenv('AIRFLOW_VAR_S3_BUCKET_NAME', 'phamarcy-ehr')
        # Lấy AWS Region từ biến môi trường hoặc đặt mặc định
        aws_region = os.getenv('AIRFLOW_VAR_AWS_REGION', 'ap-southeast-1') # Ví dụ: Singapore region

        s3_client = boto3.client(
            "s3",
            endpoint_url=os.getenv("MINIO_ENDPOINT_URL", "http://localhost:9000"),
            aws_access_key_id=os.getenv("AIRFLOW_VAR_MINIO_ROOT_USER", "minioadmin"),
            aws_secret_access_key=os.getenv("AIRFLOW_VAR_MINIO_ROOT_PASSWORD", "minioadmin"),
            config=Config(signature_version='s3v4'),
            region_name=os.getenv("MINIO_REGION", "us-east-1")
        )
        
        all_s3_urls_for_record = [] # Danh sách để chứa tất cả các URL S3 cho bản ghi y tế này

        for lab_test in lab_tests:
            file_attachments = lab_test.get('file_attachments', [])
            for attachment in file_attachments:
                original_url = attachment.get('url')
                filename = attachment.get('filename')
                file_type = attachment.get('file_type', 'application/octet-stream') # Lấy kiểu tệp

                if original_url and filename:
                    # --- Mô phỏng Tải xuống Nội dung Tệp ---
                    # Trong một kịch bản thực tế, bạn sẽ dùng requests.get(original_url)
                    # content = requests.get(original_url).content
                    # Để minh họa, tạo nội dung giả lập
                    dummy_content = f"Đây là nội dung giả lập của tệp {filename} từ {original_url}."
                    
                    s3_key = f"ehr_patient_files/{filename}" # Đường dẫn trong S3 bucket
                    
                    try:
                        # --- Thực hiện Tải lên S3 ---
                        s3_client.put_object(
                            Bucket=s3_bucket_name,
                            Key=s3_key,
                            Body=dummy_content.encode('utf-8'), # Nội dung tệp
                            ContentType=file_type # Kiểu nội dung
                        )
                        # Tạo URL S3 sau khi tải lên thành công
                        s3_url = f"s3://{s3_bucket_name}/{s3_key}"
                        # Hoặc lấy URL HTTP công khai nếu bucket có cấu hình phù hợp (phụ thuộc vào quyền truy cập bucket)
                        # s3_url = f"https://{s3_bucket_name}.s3.{aws_region}.amazonaws.com/{s3_key}" 
                        
                        print(f"✅ Đã tải thành công '{filename}' lên S3: {s3_url}")
                        all_s3_urls_for_record.append(s3_url)

                    except ClientError as e:
                        print(f"❌ Lỗi khi tải '{filename}' lên S3: {e}")
                        # Nếu tải lên thất bại, không thêm URL S3 này
                        # Tùy thuộc vào yêu cầu nghiệp vụ, bạn có thể raise AirflowException
                        # hoặc ghi log và tiếp tục. Ở đây, tôi sẽ ghi log và tiếp tục.
                    except Exception as e:
                        print(f"❌ Lỗi không mong muốn khi tải '{filename}' lên S3: {e}")
                
        # Lưu trữ danh sách các URL S3 vào medical_record của raw_data
        medical_record['s3_file_attachment_urls'] = all_s3_urls_for_record
        
        print(f"✅ Đã thu thập {len(all_s3_urls_for_record)} URL S3 cho hồ sơ y tế này.")
        return processed_data
    
    @task
    def insert_or_update_patient(patient_action_data: dict):
        """
        Thực hiện hành động đã xác định (chèn hoặc cập nhật) cho DimPatient.
        """
        client = get_clickhouse_client()
        db_name = os.getenv('CLICKHOUSE_DATABASE', 'default')

        action = patient_action_data['action']
        patient_key = patient_action_data['new_patient_key']
        patient_source_id = patient_action_data['patient_source_id']
        citizen_id = patient_action_data['citizen_id']
        full_name = patient_action_data['full_name']
        date_of_birth = patient_action_data['date_of_birth']
        gender = patient_action_data['gender']
        address = patient_action_data['address']
        start_date = patient_action_data['start_date']
        end_date = patient_action_data['end_date']
        is_current = 1 if patient_action_data['is_current'] else 0

        if action == 'update_and_insert':
            old_record_end_date = patient_action_data['old_record_end_date']

            # Cập nhật bản ghi cũ: đặt IsCurrent = false và EndDate
            # Sử dụng PatientSourceID để đảm bảo cập nhật đúng bản ghi (cho bệnh nhân logic)
            update_query = f"""
                ALTER TABLE {db_name}.DimPatient UPDATE
                EndDate = toDate('{old_record_end_date.isoformat()}'),
                IsCurrent = false
                WHERE PatientSourceID = '{patient_source_id}' AND IsCurrent = true
            """
            print(f"Đang thực thi cập nhật cho bản ghi DimPatient cũ: {update_query}")
            client.command(update_query)
            print(f"✅ Đã cập nhật bản ghi DimPatient cũ cho {patient_source_id}.")

            # Chèn bản ghi mới
            insert_query = f"""
                INSERT INTO {db_name}.DimPatient (PatientKey, CitizenID, PatientSourceID, FullName, DateOfBirth, Gender, Address, StartDate, EndDate, Barcode, IsCurrent) VALUES
                ({patient_key}, '{citizen_id}','{patient_source_id}', '{full_name}', {f"toDate('{date_of_birth.isoformat()}')" if date_of_birth else 'NULL'}, '{gender}', '{address}', toDate('{start_date.isoformat()}'), toDate('{end_date.isoformat()}'), '', {is_current})
            """
            print(f"Đang thực thi chèn cho bản ghi DimPatient mới: {insert_query}")
            client.command(insert_query)
            print(f"✅ Đã chèn bản ghi DimPatient mới cho {patient_source_id}.")

        elif action == 'insert':
            # Chèn một bản ghi hoàn toàn mới
            insert_query = f"""
                INSERT INTO {db_name}.DimPatient (PatientKey, PatientSourceID, FullName, DateOfBirth, Gender, Address, StartDate, EndDate, Barcode, IsCurrent) VALUES
                ({patient_key}, '{patient_source_id}', '{full_name}', {f"toDate('{date_of_birth.isoformat()}')" if date_of_birth else 'NULL'}, '{gender}', '{address}', toDate('{start_date.isoformat()}'), toDate('{end_date.isoformat()}'), '', {is_current})
            """
            print(f"Đang thực thi chèn cho DimPatient mới: {insert_query}")
            client.command(insert_query)
            print(f"✅ Đã chèn bản ghi DimPatient mới cho {patient_source_id}.")
        
        elif action == 'no_change_patient_dim':
            print(f"ℹ️ Không cần thay đổi DimPatient cho {patient_source_id} vì ngày hẹn không mới hơn.")

        # Trả về PatientKey để các tác vụ tiếp theo sử dụng
        return patient_key

    @task
    def process_and_insert_dimensions(raw_data: dict, patient_key: int) -> dict:
        """
        Xử lý và chèn/cập nhật dữ liệu cho các bảng dimension khác
        (DimDate, DimTest, DimDiagnosis, DimProvider, DimLab, DimTestRun, DimNIPT).
        Trả về một dictionary các khóa dimension đã tạo/truy xuất.
        """
        client = get_clickhouse_client()
        db_name = os.getenv('CLICKHOUSE_DATABASE', 'default')
        
        dim_keys = {
            'patient_key': patient_key
        }

        # --- DimDate (Khóa ngày cho ngày hẹn/hồ sơ y tế) ---
        appointment_date_str = raw_data['data']['appointment']['date']
        medical_record_start_at_str = raw_data['data']['medical_record']['start_at']
        prescription_issued_date_str = raw_data['data']['medical_record']['prescription']['issuedDate']
        
        # Chuyển đổi sang đối tượng datetime
        appointment_dt = datetime.fromisoformat(appointment_date_str.replace('Z', '+00:00'))
        medical_record_dt = datetime.fromisoformat(medical_record_start_at_str.replace('Z', '+00:00'))
        prescription_issued_dt = datetime.fromisoformat(prescription_issued_date_str.replace('Z', '+00:00'))

        # Xử lý Dimension ngày (đơn giản: chèn nếu chưa tồn tại)
        def get_or_create_date_key(dt_obj: datetime) -> int:
            full_date = dt_obj.date()
            date_key = int(full_date.strftime('%Y%m%d')) # YYYYMMDD làm khóa
            
            # Kiểm tra xem DateKey có tồn tại không
            query = f"SELECT DateKey FROM {db_name}.DimDate WHERE DateKey = {date_key}"
            if not client.query(query).result_rows:
                # Chèn ngày mới
                insert_query = f"""
                    INSERT INTO {db_name}.DimDate (DateKey, FullDate, Year, Quarter, Month, MonthName, Day, DayOfWeek) VALUES
                    ({date_key}, toDate('{full_date.isoformat()}'), {full_date.year}, {((full_date.month - 1) // 3) + 1}, {full_date.month}, '{full_date.strftime('%B')}', {full_date.day}, '{full_date.strftime('%A')}')
                """
                client.command(insert_query)
                print(f"✅ Đã chèn DimDate mới: {full_date.isoformat()}")
            return date_key

        dim_keys['date_received_key'] = get_or_create_date_key(appointment_dt) # Giả sử ngày hẹn là ngày nhận
        dim_keys['date_reported_key'] = get_or_create_date_key(prescription_issued_dt) # Giả sử ngày cấp đơn thuốc là ngày báo cáo

        # --- DimTest (từ lab_test) ---
        dim_keys['test_keys'] = []
        for lab_test in raw_data['data']['medical_record'].get('lab_test', []):
            test_name = lab_test.get('test_name')
            test_type = lab_test.get('test_type') # Ánh xạ tới TestCategory

            if test_name:
                test_code = test_name.replace(" ", "_").upper() # Tạo mã đơn giản
                test_key = generate_key(test_code)

                # Kiểm tra xem TestKey có tồn tại không
                query = f"SELECT TestKey FROM {db_name}.DimTest WHERE TestKey = {test_key}"
                if not client.query(query).result_rows:
                    insert_query = f"""
                        INSERT INTO {db_name}.DimTest (TestKey, TestCode, TestName, TestCategory) VALUES
                        ({test_key}, '{test_code}', '{test_name}', '{test_type}')
                    """
                    client.command(insert_query)
                    print(f"✅ Đã chèn DimTest mới: {test_name}")
                dim_keys['test_keys'].append(test_key)
            else:
                dim_keys['test_keys'].append(None) # Giữ None nếu không có tên xét nghiệm

        # --- DimDiagnosis ---
        diagnosis_description = raw_data['data']['medical_record'].get('diagnoses')
        if diagnosis_description:
            diagnosis_key = generate_key(diagnosis_description)
            query = f"SELECT DiagnosisKey FROM {db_name}.DimDiagnosis WHERE DiagnosisKey = {diagnosis_key}"
            if not client.query(query).result_rows:
                insert_query = f"""
                    INSERT INTO {db_name}.DimDiagnosis (DiagnosisKey, DiagnosisDescription) VALUES
                    ({diagnosis_key}, '{diagnosis_description}')
                """
                client.command(insert_query)
                print(f"✅ Đã chèn DimDiagnosis mới: {diagnosis_description}")
            dim_keys['diagnosis_key'] = diagnosis_key
        else:
            dim_keys['diagnosis_key'] = None
        
        # --- DimProvider (Thông tin bác sĩ) ---
        doctor_data = raw_data['data']['medical_record'].get('doctor', {})
        doctor_name = doctor_data.get('name')
        doctor_id_str = doctor_data.get('id') # Chuỗi UUID
        
        if doctor_name:
            provider_key = generate_key(f"{doctor_id_str}-{doctor_name}") # Sử dụng ID để tăng tính duy nhất
            query = f"SELECT ProviderKey FROM {db_name}.DimProvider WHERE ProviderKey = {provider_key}"
            if not client.query(query).result_rows:
                # Cố gắng chuyển đổi phần đầu của UUID sang UInt32
                doctor_id_uint32 = doctor_id_str
                if isinstance(doctor_id_str,str):
                    try:
                        # Lấy 8 ký tự đầu của UUID và chuyển đổi thành số nguyên
                        doctor_id_uint32 = int(doctor_id_str.replace('-', '')[:6], 16)
                    except ValueError:
                        print(f"Cảnh báo: Không thể chuyển đổi DoctorId '{doctor_id_str}' sang UInt32. Sẽ chèn NULL.")
                insert_query = f"""
                    INSERT INTO {db_name}.DimProvider (ProviderKey, DoctorName, DoctorId, ClinicName, ClinicLocation) VALUES
                    ({provider_key}, '{doctor_name}', {doctor_id_uint32 if doctor_id_uint32 is not None else 'NULL'}, NULL, NULL)
                """
                client.command(insert_query)
                print(f"✅ Đã chèn DimProvider mới: {doctor_name}")
            dim_keys['provider_key'] = provider_key
        else:
            dim_keys['provider_key'] = None

        # --- DimLab (Sử dụng một barcode giả định vì không có trong dữ liệu bệnh nhân) ---
        appointment_id = raw_data['data']['appointment']['id']
        derived_barcode = f"APPT-{appointment_id}" # Ví dụ về việc tạo barcode
        lab_code = "UNKNOWN_LAB" # Mặc định vì không được cung cấp

        lab_key = generate_key(derived_barcode)
        # Kiểm tra theo Barcode vì nó là Primary Key
        query = f"SELECT LabKey FROM {db_name}.DimLab WHERE Barcode = '{derived_barcode}'"
        result = client.query(query).result_rows
        if not result:
            insert_query = f"""
                INSERT INTO {db_name}.DimLab (LabKey, Barcode, LabCode) VALUES
                ({lab_key}, '{derived_barcode}', '{lab_code}')
            """
            client.command(insert_query)
            print(f"✅ Đã chèn DimLab mới: {derived_barcode}")
        else:
            # Nếu tồn tại, truy xuất LabKey của nó
            lab_key = result[0][0]
            print(f"ℹ️ DimLab cho barcode {derived_barcode} đã tồn tại với Key {lab_key}.")

        dim_keys['lab_key'] = lab_key

        # --- DimTestRun (Mới trong schema này) ---
        # Lưu toàn bộ raw JSON data vào trường EHR_url để có thể truy xuất lại đầy đủ thông tin
        case_id = raw_data['data']['appointment']['id']
        
        # Chuyển toàn bộ raw_data thành JSON string để lưu vào EHR_url
        # Escape single quotes để tránh lỗi SQL injection
        raw_json_string = json.dumps(raw_data, ensure_ascii=False)
        ehr_url_for_dimtestrun = raw_json_string.replace("'", "''")  # Escape single quotes cho SQL
        print(f"Đã chuẩn bị raw JSON data cho DimTestRun.EHR_url (length: {len(ehr_url_for_dimtestrun)} chars)")

        test_run_key = generate_key(case_id)
        query = f"SELECT TestRunKey FROM {db_name}.DimTestRun WHERE CaseID = '{case_id}'"
        result = client.query(query).result_rows
        if not result:
            insert_query = f"""
                INSERT INTO {db_name}.DimTestRun (TestRunKey, CaseID, EHR_url, result_etl_url, fastQ1,fastQ2) VALUES
                ({test_run_key}, '{case_id}', '{ehr_url_for_dimtestrun}', NULL, NULL,NULL)
            """
            client.command(insert_query)
            print(f"✅ Đã chèn DimTestRun mới: {case_id} với raw JSON data trong EHR_url.")
        else:
            test_run_key = result[0][0] 
            print(f"ℹ️ DimTestRun cho CaseID {case_id} đã tồn tại với Key {test_run_key}. Cập nhật raw JSON data.")
            # Cập nhật EHR_url với raw JSON data mới
            update_query = f"""
                ALTER TABLE {db_name}.DimTestRun UPDATE EHR_url = '{ehr_url_for_dimtestrun}'
                WHERE TestRunKey = {test_run_key}
            """
            client.command(update_query)
            print(f"✅ Đã cập nhật raw JSON data cho DimTestRun {test_run_key}.")

        dim_keys['test_run_key'] = test_run_key

        # --- DimNIPT (Giả sử không có dữ liệu NIPT cụ thể từ JSON hiện tại) ---
        # Schema này ngụ ý đây là cho các xét nghiệm liên quan đến thai kỳ.
        # Dữ liệu hiện tại không chứa chi tiết thai kỳ rõ ràng.
        # Chúng ta sẽ chèn một bản ghi NIPT mặc định hoặc để trống nếu không có dữ liệu NIPT cụ thể.
        dim_keys['pregnancy_key'] = None # Không có thông tin NIPT cụ thể trong JSON được cung cấp

        return dim_keys

    @task
    def insert_fact_data(raw_data: dict, dim_keys: dict):
        """
        Chèn dữ liệu vào bảng FactGeneticTestResult bằng cách sử dụng các khóa dimension đã tạo.
        Mỗi `lab_test` trong dữ liệu đầu vào sẽ tạo ra một bản ghi Fact riêng biệt.
        """
        client = get_clickhouse_client()
        db_name = os.getenv('CLICKHOUSE_DATABASE', 'default')

        patient_key = dim_keys['patient_key']
        date_received_key = dim_keys['date_received_key']
        date_reported_key = dim_keys['date_reported_key']
        diagnosis_key = dim_keys['diagnosis_key']
        provider_key = dim_keys['provider_key']
        lab_key = dim_keys['lab_key']
        test_run_key = dim_keys['test_run_key']
        pregnancy_key = dim_keys['pregnancy_key'] # Sẽ là None cho dữ liệu này

        # DateReceived cho bảng Fact (được sử dụng cho phân vùng)
        date_received = datetime.fromisoformat(raw_data['data']['appointment']['date'].replace('Z', '+00:00'))
        print(date_received)
        # Lặp qua các test_keys (mỗi lab_test có thể tạo một bản ghi Fact)
        if not dim_keys['test_keys']:
            print("Không có dữ liệu lab_test để chèn vào FactGeneticTestResult.")
            return

        for i, test_key in enumerate(dim_keys['test_keys']):
            # Không có dữ liệu genomic locus hoặc variant cụ thể trong input JSON cho các lab test này.
            # Vì vậy, GenomicLocusKey và VariantKey sẽ là NULL.
            check_duplicate_query = f"""
                SELECT 1
                FROM FactGeneticTestResult
                WHERE PatientKey = {patient_key} AND LabKey = {lab_key}
                LIMIT 1
            """
            
            # Thực thi truy vấn kiểm tra. Sử dụng execute để lấy kết quả.
            # clickhouse-driver trả về list of tuples cho kết quả.
            existing_record = client.query(check_duplicate_query)

            if existing_record.result_rows: # Nếu list không rỗng, có nghĩa là đã tìm thấy bản ghi
                print(existing_record.result_rows)
                print(f"⏩ Bỏ qua: Bản ghi FactGeneticTestResult với PatientKey '{patient_key}' và LabKey '{lab_key}' đã tồn tại trong DB.")
                continue # Bỏ qua vòng lặp hiện tại và không chèn bản ghi này
            
            
            formatted_date_received_str = date_received.strftime('%Y-%m-%d %H:%M:%S')
            insert_query = f"""
                INSERT INTO {db_name}.FactGeneticTestResult (
                    PatientKey, TestKey, GenomicLocusKey, VariantKey, ProviderKey,
                    LabKey, DiagnosisKey, PregnancyKey, DateReceivedKey, DateReportedKey, TestRunKey, Location, DateReceived
                ) VALUES (
                    {patient_key},
                    {f"{test_key}" if test_key is not None else 'NULL'},
                    NULL, -- Không có dữ liệu GenomicLocus trong input
                    NULL, -- Không có dữ liệu Variant trong input
                    {f"{provider_key}" if provider_key is not None else 'NULL'},
                    {f"{lab_key}" if lab_key is not None else 'NULL'},
                    {f"{diagnosis_key}" if diagnosis_key is not None else 'NULL'},
                    {f"{pregnancy_key}" if pregnancy_key is not None else 'NULL'},
                    {date_received_key},
                    {date_reported_key},
                    {f"{test_run_key}" if test_run_key is not None else 'NULL'},
                    'pharmacy',
                    toDateTime('{formatted_date_received_str}')
                )
            """
            print(f"Đang chèn FactGeneticTestResult cho xét nghiệm {i+1}: {insert_query}")
            client.command(insert_query)
        
        print(f"✅ Đã hoàn tất xử lý bản ghi FactGeneticTestResult cho PatientKey: {patient_key}.")


    # --- Định nghĩa luồng tác vụ (Task Flow Definition) ---
    raw_patient_data = extract_data()
    upload_data_input_to_s3_data = upload_data_input_to_s3(data_payload = raw_patient_data)
    s3_processed_raw_data = process_file_attachments_for_s3(raw_data=raw_patient_data)
    patient_processed_data = process_patient_data(raw_data=s3_processed_raw_data)
    patient_dim_key = insert_or_update_patient(patient_action_data=patient_processed_data)
    other_dim_keys = process_and_insert_dimensions(raw_data=raw_patient_data, patient_key=patient_dim_key)
    insert_fact_data(raw_data=raw_patient_data, dim_keys=other_dim_keys)

# Khởi tạo DAG
pharmacy_patient_info_etl()