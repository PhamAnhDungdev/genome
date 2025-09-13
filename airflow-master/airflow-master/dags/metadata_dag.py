import os
import re
import json
import logging
from pathlib import Path
from datetime import datetime
from typing import Dict, List, Any
from difflib import SequenceMatcher

# Airflow & Cloud Imports
from airflow.decorators import dag, task
from dotenv import load_dotenv
import boto3
from botocore.client import Config
import clickhouse_connect

# LangChain & ML Imports
import fitz  # PyMuPDF
from langchain_community.document_loaders import PyPDFDirectoryLoader
from langchain_text_splitters import RecursiveCharacterTextSplitter
from langchain_chroma import Chroma
from langchain_openai import OpenAIEmbeddings
from langchain_core.documents import Document
from airflow.exceptions import AirflowException
from airflow.providers.postgres.hooks.postgres import PostgresHook
# --- CẤU HÌNH VÀ BIẾN TOÀN CỤC ---
logger = logging.getLogger(__name__)
load_dotenv()

# S3/MinIO & Download Config
BUCKET_NAME = os.getenv("AIRFLOW_VAR_BUCKET_NAME", "bio")
DOWNLOAD_FOLDER = os.getenv("AIRFLOW_VAR_DOWNLOAD_DIR", "downloaded_data")
MINIO_ENDPOINT_URL = os.getenv("AIRFLOW_VAR_MINIO_ENDPOINT_URL", "http://host.docker.internal:9000")
MINIO_ROOT_USER = os.getenv("AIRFLOW_VAR_MINIO_ROOT_USER", "minioadmin")
MINIO_ROOT_PASSWORD = os.getenv("AIRFLOW_VAR_MINIO_ROOT_PASSWORD", "minioadmin")

# ClickHouse Config
CLICKHOUSE_HOST = os.getenv('AIRFLOW_VAR_CLICKHOUSE_HOST', 'host.docker.internal')
CLICKHOUSE_PORT = int(os.getenv('AIRFLOW_VAR_CLICKHOUSE_PORT', '18123'))
CLICKHOUSE_USER = os.getenv('AIRFLOW_VAR_CLICKHOUSE_USER', 'default')
CLICKHOUSE_PASSWORD = os.getenv('AIRFLOW_VAR_CLICKHOUSE_PASSWORD', 'changeme')
DATABASE_NAME = 'default'

# Vector DB Config
VECTOR_STORE_PATH = "notebook/ai_search/chroma_db_hybrid"


# =============================================================================
# === HELPER FUNCTIONS (Logic nghiệp vụ, không phải là Airflow Tasks)
# =============================================================================

def extract_key_value_pairs(words):
    """
    Trích xuất các cặp key-value từ một danh sách các "words" của PyMuPDF.
    Logic dựa trên việc tìm dấu ':' và ghép các từ trên cùng một dòng.
    """
    key_value_pairs = {}

    for i, word in enumerate(words):
        text = word[4]
        if text != ":":
            continue

        # Xác định line_no của từ trước và sau dấu ":"
        if i == 0 or i == len(words) - 1:
            continue  # bỏ qua nếu ":" ở đầu hoặc cuối danh sách

        prev_line_no = words[i - 1][6]
        prev_block_no = words[i - 1][5]
        next_line_no = words[i + 1][6]
        next_block_no = words[i + 1][5]

        # Lấy các từ thuộc dòng trước
        key_tokens = []
        j = i - 1
        while j >= 0 and words[j][6] == prev_line_no and words[j][5] == prev_block_no:
            key_tokens.append(words[j][4])
            j -= 1
        key_tokens.reverse()

        # print("***")
        # print(i)
        # print(key_tokens)
        # print("---")
        # Lấy các từ thuộc dòng sau
        value_tokens = []
        j = i + 1
        while j < len(words) and words[j][6] == next_line_no and words[j][5] == next_block_no:
            value_tokens.append(words[j][4])
            j += 1

        # Ghép key–value
        key = ' '.join(key_tokens).strip()
        value = ' '.join(value_tokens).strip()
        if key and value:
            key_value_pairs[key] = value

    return key_value_pairs

def extract_results_table(text_content: str) -> List[Dict[str, str]]:
    results = []
    # (Copy các pattern regex từ file gốc của bạn vào đây)
    onco_pattern = re.compile(r'^(?P<gene>[A-Z0-9/]+)\s+(?P<variant>.+?_c\..+?\(.+?\)|Chưa phát hiện.+?|Không phát hiện.+?)\s+(?P<ratio>[\d.,]+%)?$', re.MULTILINE)
    for match in onco_pattern.finditer(text_content): results.append({'locus': match.group('gene').strip(), 'variant': match.group('variant').strip(), 'value': match.group('ratio').strip() if match.group('ratio') else None})
    nipt_pattern = re.compile(r'^(?P<locus>Tam bội NST \d+ \(Trisomy \d+\)|Nhiễm sắc thể \d+|Lệch bội NST giới tính .*)\s+(?P<z_score>[-\d.]+)?\s*(?P<result_text>Không phát hiện bất thường\*|Phát hiện bất thường\*)$', re.MULTILINE)
    for match in nipt_pattern.finditer(text_content): results.append({'locus': match.group('locus').strip(), 'variant': match.group('result_text').strip(), 'value': match.group('z_score').strip() if match.group('z_score') else None})
    return results

def extract_report_title(text_content: str) -> str:
    VIETNAMESE_TITLE_PATTERNS = ["KẾT QUẢ XÉT NGHIỆM TIỀN SINH KHÔNG XÂM LẤN", "PHỤ LỤC KẾT QUẢ XÉT NGHIỆM SÀNG LỌC", "KẾT QUẢ PHÂN TÍCH ĐỘT BIẾN GEN"]
    def normalize(text): return re.sub(r'\s+', ' ', text.replace('\n', ' ').strip()).lower()
    lines = text_content.split('\n')[:20]
    for line in lines:
        normalized_line = normalize(line)
        for pattern in VIETNAMESE_TITLE_PATTERNS:
            if normalize(pattern) in normalized_line or SequenceMatcher(None, normalize(pattern), normalized_line).ratio() > 0.9: return pattern
    return "Unknown Report Type"

def transform_case_data(raw_data: Dict[str, Any]) -> Dict[str, Any]:
    logger.info(raw_data)
    # --- Các hàm helper nội bộ cho transform ---
    def parse_date(date_str, default_to_today=False):
        if not date_str:
                return datetime.now() if default_to_today else None

        # Loại bỏ ký tự 'Z' nếu có
        date_str = date_str.rstrip('Z')

        # Thử phân tích với định dạng ISO 8601
        try:
                return datetime.fromisoformat(date_str)
        except ValueError:
                pass

        # Nếu không thành công, thử với các định dạng khác
        for fmt in ('%d/%m/%Y', '%Y-%m-%d'):
                try:
                        return datetime.strptime(str(date_str), fmt)
                except (ValueError, TypeError):
                        pass

        # Trả về None nếu không phân tích được
        return None
    def parse_float(float_str):
        if float_str is None: return None
        try: return float(str(float_str).replace('%', '').replace(',', '.'))
        except (ValueError, AttributeError): return None
    def enrich_test_info(test_code, test_title):
        title = (test_title or "").lower()
        if "nipt" in title or "tiền sinh không xâm lấn" in title: return "Non-Invasive Prenatal Test", "Prenatal"
        if "đột biến gen" in title: return f"Oncology Gene Panel ({test_code})", "Oncology"
        return "Unknown Test", "Unknown"
    def enrich_locus_info(locus_name):
        name = (locus_name or "").lower()
        if "nst" in name or "nhiễm sắc thể" in name: return "Chromosome"
        if locus_name in ["TMB", "MSI"]: return "Biomarker"
        return "Gene"
    def enrich_variant_info(variant_desc):
        desc = (variant_desc or "").lower()
        if "không phát hiện" in desc or "chưa phát hiện" in desc: return "Normal", "Benign", "Negative"
        if "fs" in desc or "del" in desc or "ins" in desc or "dup" in desc: return "Frameshift/Indel", "Likely Pathogenic", "Positive"
        return "Unknown", "Uncertain", "Inconclusive"
    def parse_gestational_age(age_str):
        if not age_str: return None, None
        match = re.match(r'(\d+)w(\d*)d?', str(age_str), re.IGNORECASE)
        return (int(match.group(1)), int(match.group(2) or 0)) if match else (None, None)

    # --- Logic chính của transform ---
    test_name, test_category = enrich_test_info(raw_data.get('labcode'), raw_data.get('report_title')) or (raw_data.get('document_name'),raw_data.get('document_name'))
    gest_weeks, gest_days = parse_gestational_age(raw_data.get('tuần thai'))
    gender_raw = raw_data.get('gender') or raw_data.get('giới tính')
    transformed = {
        'patient_source_id': raw_data.get('medical_record_id') or raw_data.get('mã hồ sơ') or raw_data.get('citizen_id'),
        'patient_name': raw_data.get('full_name') or raw_data.get('họ tên'),
        'patient_dob': parse_date(raw_data.get('dob')) or parse_date(raw_data.get('ngày sinh')) or parse_date(raw_data.get('date_of_birth')),
        'patient_gender': 'Male' if gender_raw.lower() in ['nam', 'male'] else 'Female',
        'address': raw_data.get('address') or raw_data.get('địa chỉ') ,
        'test_code': raw_data.get('labcode')  or raw_data.get('lab code') ,
        'test_name': test_name,
        "citizen_id": raw_data.get("citizen_id"),
        'test_category': test_category,
        'doctor_name': raw_data.get('BSCĐ') or raw_data.get('doctor'),
        'doctor_id': raw_data.get('doctor_id'),
        'clinic_name': raw_data.get('clinic'),
        'labcode': raw_data.get('labcode')  or raw_data.get('lab code') ,
        'barcode': raw_data.get('barcode')  or raw_data.get('Bar Code'),
        'diagnosis': raw_data.get('diagnosis')  or raw_data.get('chẩn đoán') ,
        'gestational_week': gest_weeks,
        'gestational_day': gest_days,
        'pregnancy_type': raw_data.get('Đa thai hoặc đa thai tiêu biến'),
        'date_received': parse_date(raw_data.get('ngày nhận mẫu') or raw_data.get("sample_collection_date"), default_to_today=True),
        'date_reported': parse_date(raw_data.get('ngày trả kq')),
        'cfdna_percent': parse_float(raw_data.get('cfdna_thai_nhi')),
        'results': [
            {
                'locus_name': r.get('locus'),
                'locus_type': enrich_locus_info(r.get('locus')),
                'variant_name': r.get('variant'),
                'variant_type': enrich_variant_info(r.get('variant'))[0],
                'clinical_significance': enrich_variant_info(r.get('variant'))[1],
                'result_interpretation': enrich_variant_info(r.get('variant'))[2],
                'measure_value': parse_float(r.get('value')),
            } for r in raw_data.get('results', [])
        ]
    }
    return transformed

def get_clickhouse_client():
    """Tạo và trả về một client ClickHouse."""
    try:
        client = clickhouse_connect.get_client(
            host=CLICKHOUSE_HOST, port=CLICKHOUSE_PORT,
            user=CLICKHOUSE_USER, password=CLICKHOUSE_PASSWORD, database=DATABASE_NAME
        )
        logger.info("Successfully connected to ClickHouse.")
        return client
    except Exception as e:
        logger.error(f"Failed to connect to ClickHouse: {e}")
        raise

# =============================================================================
# === ĐỊNH NGHĨA DAG VÀ CÁC TASK
# =============================================================================

@dag(
    dag_id='s3_download_process_dag',
    default_args={'owner': 'airflow', 'depends_on_past': False, 'start_date': datetime(2023, 1, 1), 'retries': 1},
    description='Tải file từ S3, xử lý, lưu vào ClickHouse và cập nhật Vector DB trong một file.',
    schedule=None,
    catchup=False,
    tags=['s3', 'clickhouse', 'process',"download"],
    params={
         "link_bio": "bio/patient_1",
         "doctor_id": "bio/patient_1",
         "labcode": "bio/patient_1",
         "barcode": "bio/patient_1",
         "patient_id": "31",
         "citizen_id": "31"
     },
)
def s3_processing_dag():

    @task
    def start_and_cleanup_task(params: dict):
        logger.info(CLICKHOUSE_HOST)
        logger.info(params)
        download_path = Path(DOWNLOAD_FOLDER)
        os.makedirs(download_path, exist_ok=True)
        for item in download_path.rglob('*'):
            if item.is_file():
                item.unlink()
        logger.info(f"Cleaned download folder: {download_path}")
        data_return = {
            'link_bio': params["link_bio"],
            'doctor_id': params["doctor_id"],
            'labcode': params["labcode"],
            'barcode': params["barcode"],
            "patient_id": params["patient_id"],
            'citizen_id': params["citizen_id"]
        }
        return data_return

    @task
    def download_files_from_s3(data: dict):
        bucket, patient_id = data["link_bio"].split("/")
        s3_client = boto3.client(
            "s3",
            endpoint_url=os.getenv("MINIO_ENDPOINT_URL", "http://localhost:9000"),
            aws_access_key_id=os.getenv("AIRFLOW_VAR_MINIO_ROOT_USER", "minioadmin"),
            aws_secret_access_key=os.getenv("AIRFLOW_VAR_MINIO_ROOT_PASSWORD", "minioadmin"),
            config=Config(signature_version='s3v4'),
            region_name=os.getenv("MINIO_REGION", "us-east-1")
        )
        paginator = s3_client.get_paginator('list_objects_v2')
        pages = paginator.paginate(Bucket=bucket)
        downloaded_files_info = []
        found_files_count = 0

        for page in pages:
            if "Contents" in page:
                for obj in page["Contents"]:
                    object_key = obj["Key"]
                    if patient_id in object_key:
                        if object_key.endswith('/'):
                            continue
                        if object_key.lower().endswith(('.pdf', '.json')):
                            found_files_count += 1
                            local_file_path = os.path.join(DOWNLOAD_FOLDER, object_key)
                            os.makedirs(os.path.dirname(local_file_path), exist_ok=True)
                            try:
                                s3_client.download_file(bucket, object_key, local_file_path)
                                logger.info(f"✅ Downloaded: s3://{bucket}/{object_key} to {local_file_path}")
                                downloaded_files_info.append({"key": object_key, "saved_to": os.path.abspath(local_file_path)})
                            except Exception as e:
                                logger.error(f"Download failed for: {object_key}: {e}")
                                downloaded_files_info.append({"key": object_key, "status": "failed"})
            if not found_files_count:
                raise Exception(f"No .pdf or .json files found in bucket '{bucket}'.")
        logger.info(f"{data}.")
        data["download_folder"]=os.path.join(DOWNLOAD_FOLDER, patient_id)
        logger.info(f"{data}.")
        return data
    
    
    @task
    def extract_and_merge_data_task(data: dict) -> Dict[str, Any]:
        """Trích xuất dữ liệu từ các file PDF, JSON và gộp chúng lại."""
        logger.info(f"Starting data extraction and merging with {data}.")
        logger.info(f"{data['download_folder']}")
        report_dir = Path(data["download_folder"])
        
        # 1. Trích xuất từ file JSON chính
        json_files = list(report_dir.rglob("*.json"))
        base_data= {}
        if json_files:
            with open(json_files[0], 'r', encoding='utf-8') as f:
                base_data = json.load(f)

        # 2. Trích xuất từ các file PDF
        pdf_reports = []
        for pdf_path in report_dir.rglob("*.pdf"):
            try:
                doc = fitz.open(pdf_path)
                all_words, full_text = [], ""
                for page in doc:
                    all_words.extend(page.get_text("words", sort=True))
                    full_text += page.get_text("text", sort=True)
                doc.close()
                
                pdf_data = extract_key_value_pairs(all_words)
                pdf_data['results'] = extract_results_table(full_text)
                pdf_data['report_title'] = extract_report_title(full_text)
                pdf_data['source_filename'] = pdf_path.name
                pdf_reports.append(pdf_data)
                logger.info(f"Successfully extracted data from {pdf_path.name}")
            except Exception as e:
                logger.error(f"Error processing PDF {pdf_path.name}: {e}")
        
        # 3. Gộp dữ liệu
        base_data['reports'] = pdf_reports
        logger.info(f"Successfully merged data for case {base_data}")
        merged = {}

        for report_data in base_data.get("reports", []):
            for key, value in report_data.items():
                if key == "results":
                    # Nối danh sách kết quả
                    if "results" not in merged:
                        merged["results"] = []
                    merged["results"].extend(value)
                else:
                    # Với các key khác, giữ giá trị đầu tiên xuất hiện
                    if key not in merged:
                        if value == "N/A" or value == "null":
                            merged[key] = None
                        else:
                            merged[key] = value

        # Giữ lại các key ban đầu trong data (ví dụ 'Họ tên') mà không đè
        for key, value in base_data.items():
            logger.info(f"Successfully base data for case {key}: {value}")
            if key != "reports":
                if value == "N/A" or value == "null":
                    merged[key] = None
                else:
                    merged[key] = value
        if merged:
            data_lower = {k.lower(): v for k, v in merged.items()}
        else:
            data_lower = {k.lower(): v for k, v in base_data.items()}
        logger.info(f"Successfully data_lower data for case {data_lower}")
        data_lower["labcode"]=data["labcode"]
        data_lower["barcode"]=data["barcode"]
        data_lower["doctor_id"]=data["doctor_id"]
        data_lower["citizen_id"]=data["citizen_id"]
        return data_lower
    
    
    @task
    def transform_data_task(raw_data: Dict[str, Any]) -> Dict[str, Any]:
        """Biến đổi dữ liệu thô sang cấu trúc chuẩn để tải vào DB."""
        logger.info(f"Transforming data for case {raw_data.get('labcode')}")
        transformed_data = transform_case_data(raw_data)
        return transformed_data

    @task
    def load_to_clickhouse_task(data: Dict[str, Any]):
        """Tải dữ liệu đã biến đổi vào ClickHouse theo mô hình star-schema."""
        client = get_clickhouse_client()
        
        # Hàm helper nội bộ để tạo khóa và chèn vào bảng dimension
        def get_or_create_dim(table: str, p_key_col: str, natural_key_cols: List[str], row_data: Dict[str, Any]):
            # Chuyển đổi natural_key_values thành tuple để có thể hash được,
            # vì list không phải là hashable. Điều này vẫn đúng và cần thiết.
            natural_key_values = tuple(row_data.get(k) for k in natural_key_cols)

            # Xử lý trường hợp tất cả natural keys đều là None hoặc không có natural keys nào được cung cấp.
            if not natural_key_cols or all(v is None for v in natural_key_values):
                logger.debug(f"All natural keys are None or no natural keys provided for table {table}. Returning default PK 0.")
                return 0 

            # --- BƯỚC 1: Kiểm tra xem bản ghi với các natural_key_cols này đã tồn tại chưa ---
            where_clauses = []
            for col in natural_key_cols: # Vòng lặp này hoạt động tốt với cả list và tuple
                value = row_data.get(col)
                if value is None:
                    where_clauses.append(f"`{col}` IS NULL")
                elif isinstance(value, str):
                    escaped_value = value.replace("'", "''")
                    where_clauses.append(f"`{col}` = '{escaped_value}'")
                else:
                    where_clauses.append(f"`{col}` = {value}")
            
            if not where_clauses:
                raise ValueError(f"Không thể tạo điều kiện WHERE cho natural keys. Kiểm tra 'natural_key_cols': {natural_key_cols} và 'row_data': {row_data}")

            natural_key_check_clause = " AND ".join(where_clauses)
            
            existing_pk_query = f"SELECT {p_key_col} FROM {table} WHERE {natural_key_check_clause} LIMIT 1"
            logger.debug(f"Checking existing natural key for {table}: {existing_pk_query}")
            
            result = client.query(existing_pk_query)
            
            if result.result_rows:
                logger.info(f"{result.result_rows}")
                existing_surrogate_key = result.result_rows[0][0]
                logger.info(f"Found existing record for natural keys in {table}. Returning PK: {existing_surrogate_key}")
                return existing_surrogate_key
            else:
                # --- BƯỚC 2: Nếu không tìm thấy bản ghi với natural keys, tạo surrogate key mới và chèn ---
                surrogate_key = int(str(abs(hash(natural_key_values)))[:6]) 

                insert_dict = {p_key_col: surrogate_key, **row_data}
                logger.info(f"Natural keys not found in {table}. Inserting new record with PK: {surrogate_key}, Data: {insert_dict}")
                
                try:
                    client.insert(table, [list(insert_dict.values())], column_names=list(insert_dict.keys()))
                    return surrogate_key
                except Exception as e:
                    logger.error(f"Error inserting new record into {table} with PK {surrogate_key}: {e}")
                    raise 

        # 1. Lấy khóa cho các dimension
        patient_key = get_or_create_dim(
            'DimPatient',
            'PatientKey',
            ['citizenID'],
            {
                'citizenID': data.get('citizen_id'),
                'PatientSourceID': data.get('patient_source_id'),
                'FullName': data.get('patient_name'),
                'DateOfBirth': data.get('patient_dob'),
                'Gender': data.get('patient_gender'),
                'Address': data.get('address'),
                'IsCurrent': True,
            }
        )

        test_key = get_or_create_dim(
            'DimTest',
            'TestKey',
            ['TestName'],
            {
                'TestCode': data.get('test_code'),
                'TestName': data.get('test_name'),
                'TestCategory': data.get('test_category'),
            }
        )

        provider_key = get_or_create_dim(
            'DimProvider',
            'ProviderKey',
            ['DoctorId'],
            {
                'DoctorName': data.get('doctor_name'),
                'DoctorId': data.get('doctor_id'),
                'ClinicName': data.get('clinic_name'),
                'ClinicLocation': data.get("clinic_location")
            }
        )

        diagnosis_key = get_or_create_dim(
            'DimDiagnosis',
            'DiagnosisKey',
            ['DiagnosisDescription'],
            {
                'DiagnosisDescription': data.get('diagnosis'),
            }
        )

        pregnancy_key = get_or_create_dim(
            'DimPregnancy',
            'PregnancyKey',
            ['GestationalWeek', 'GestationalDay'],
            {
                'GestationalWeek': data.get('gestational_week'),
                'GestationalDay': data.get('gestational_day'),
                'PregnancyType': data.get('pregnancy_type'),
            }
        )
        
        all_lab_keys = []
        all_test_run_keys = []

        lab_codes_raw = data.get('labcode')
        # Tách chuỗi labcode thành các mã riêng lẻ, loại bỏ khoảng trắng và các phần tử rỗng
        lab_codes = [lc.strip() for lc in str(lab_codes_raw).split(',') if lc.strip()] if isinstance(lab_codes_raw, (str, int)) else [str(lab_codes_raw)]
        
        # Nếu không có labcode nào được trích xuất/cung cấp, hãy sử dụng một giá trị mặc định hoặc bỏ qua
        if not lab_codes:
            lab_codes = ["UNKNOWN_LABCODE"] # Hoặc xử lý theo cách khác tùy yêu cầu nghiệp vụ
            logger.warning(f"No valid labcode found for data: {data.get('patient_source_id')}. Using default.")

        for individual_lab_code in lab_codes:
            current_lab_key = get_or_create_dim(
                'DimLab',
                'LabKey',
                ['LabCode'],
                {
                    'LabCode': individual_lab_code,
                    'Barcode': str(data.get('barcode')), # Barcode có thể liên quan đến cả lô hoặc từng labcode
                }
            )
            all_lab_keys.append(current_lab_key)

            current_test_run_key = get_or_create_dim(
                'DimTestRun',
                'TestRunKey',
                ['CaseID'], # CaseID ở đây được coi là từng labcode riêng lẻ
                {
                    'CaseID': individual_lab_code,
                }
            )
            all_test_run_keys.append(current_test_run_key)

        # 2. Chuẩn bị dữ liệu cho bảng Fact
        fact_rows = []
        fact_rows_key = []
        fact_rows_values = []
        if data.get('results', []):
            for result in data.get('results', []):
                locus_key = get_or_create_dim(
                    'DimGenomicLocus',
                    'GenomicLocusKey',
                    ['LocusName'],
                    {
                        'LocusName': result.get('locus_name'),
                        'LocusType': result.get('locus_type'),
                    }
                )

                variant_key = get_or_create_dim(
                    'DimVariant',
                    'VariantKey',
                    ['VariantName'],
                    {
                        'VariantName': result.get('variant_name'),
                        'VariantType': result.get('variant_type'),
                        'ClinicalSignificance': result.get('clinical_significance'),
                        'ResultInterpretation': result.get('result_interpretation'),
                    }
                )

                locus_type = result.get('locus_type')
                measure_value = result.get('measure_value')

                for idx in range(len(lab_codes)):
                    fact_rows.append({
                        'PatientKey': patient_key,
                        'TestKey': test_key,
                        'ProviderKey': provider_key,
                        'LabKey': all_lab_keys[idx], # Liên kết với lab key cụ thể
                        'DiagnosisKey': diagnosis_key,
                        'PregnancyKey': pregnancy_key,
                        'GenomicLocusKey': locus_key,
                        'VariantKey': variant_key,
                        "TestRunKey": all_test_run_keys[idx], # Liên kết với test run key cụ thể
                        "Location": "bdgad",
                        'DateReceived': data.get('date_received'),
                        # 'DateReported': data.get('date_reported'),
                        # 'cfDNA_Percent': data.get('cfdna_percent'), # Các trường này có thể cần điều chỉnh cách liên kết
                        # 'AlleleFrequency_Percent': parse_float(result.get('value')) if enrich_locus_info(result.get('locus')) == 'Gene' else None,
                        # 'Z_Score': parse_float(result.get('value')) if enrich_locus_info(result.get('locus')) == 'Chromosome' else None,
                    })
        else:
            locus_key = None
            variant_key = None
            locus_type = None
            for idx in range(len(lab_codes)):
                fact_rows.append({
                    'PatientKey': patient_key,
                    'TestKey': test_key,
                    'ProviderKey': provider_key,
                    'LabKey': all_lab_keys[idx],
                    'DiagnosisKey': diagnosis_key,
                    'PregnancyKey': pregnancy_key,
                    'GenomicLocusKey': None, 
                    'VariantKey': None,
                    "TestRunKey": all_test_run_keys[idx],
                    "Location": "bdgad",
                    'DateReceived': data.get('date_received'),
                    # 'DateReported': data.get('date_reported'),
                    # Các trường khác có thể là None hoặc giá trị mặc định
            })
                
        # 3. Chèn vào bảng Fact
        if fact_rows:
            client.insert('FactGeneticTestResult',  [list(row.values()) for row in fact_rows], column_names=list(fact_rows[0].keys()))
            logger.info(f"Loaded {len(fact_rows)} fact rows for case {data['test_code']}")
        else:
            logger.warning(f"No results to load for case {data['test_code']}")
            
        return data
    
    
    @task
    def update_vector_db_task(download_folder):
        """Tạo/Cập nhật Vector DB từ PDF và dữ liệu đã có trong ClickHouse."""
        logger.info("Starting vector database update.")
        logger.info(CLICKHOUSE_PASSWORD)
        all_docs = []

        # 1. Tải và xử lý các file PDF
        pdf_dir = Path(download_folder)
        if pdf_dir.exists():
            loader = PyPDFDirectoryLoader(str(pdf_dir))
            documents = loader.load()
            text_splitter = RecursiveCharacterTextSplitter(chunk_size=1000, chunk_overlap=200)
            all_docs.extend(text_splitter.split_documents(documents))
            logger.info(f"Processed {len(documents)} PDF documents.")

        # 2. Lấy dữ liệu có cấu trúc từ ClickHouse
        client = get_clickhouse_client()
        tables_to_query = ['DimPatient', 'DimTest', 'DimDiagnosis', 'DimGenomicLocus', 'DimVariant']
        for table in tables_to_query:
            try:
                # Lấy tất cả các cột kiểu String
                cols_info = client.query(f"DESCRIBE TABLE {table}").result_set
                string_cols = [row[0] for row in cols_info if 'String' in row[1]]
                for col in string_cols:
                    result = client.query_df(f"SELECT DISTINCT {col} FROM {table} WHERE {col} IS NOT NULL")
                    for value in result[col].tolist():
                        all_docs.append(Document(page_content=str(value), metadata={"source": table, "column": col}))
            except Exception as e:
                logger.warning(f"Could not query {table}: {e}")
        logger.info(f"Added documents from ClickHouse. Total documents: {len(all_docs)}.")

        # 3. Tạo embedding và lưu vào Chroma
        if not all_docs:
            logger.warning("No documents to add to vector DB. Skipping.")
            return

        embeddings = OpenAIEmbeddings(api_key=os.getenv("AIRFLOW_VAR_OPENAI_API_KEY",""))
        if Path(VECTOR_STORE_PATH).exists():
            vector_store = Chroma(embedding_function=embeddings, persist_directory=VECTOR_STORE_PATH)
            vector_store.add_documents(documents=all_docs)
        else:
            vector_store = Chroma.from_documents(documents=all_docs, embedding=embeddings, persist_directory=VECTOR_STORE_PATH)
        
        logger.info(f"Vector DB updated successfully at '{VECTOR_STORE_PATH}'.")

    @task
    def end_task():
        logger.info("Pipeline completed successfully.")
        
    @task
    def insert_postgres_metadata_status(params_from_upstream: dict):
        """
        Chèn hoặc cập nhật trạng thái metadata vào bảng PostgreSQL.
        Mặc định sẽ đặt status là TRUE.
        
        Args:
            params_from_upstream (dict): Dictionary chứa 'labcode' và 'barcode'.
            status_value (bool): Giá trị boolean để chèn/cập nhật vào cột 'status'.
                                Mặc định là TRUE.
        Returns:
            dict: Các tham số gốc từ upstream nếu việc chèn/cập nhật thành công.
        Raises:
            AirflowException: Nếu có lỗi trong quá trình chèn/cập nhật.
        """
        labcode = params_from_upstream.get("labcode")
        barcode = params_from_upstream.get("barcode")

        if not labcode or not barcode:
            error_msg = "Thiếu 'labcode' hoặc 'barcode' trong params_from_upstream để chèn trạng thái metadata."
            logger.error(error_msg)
            raise AirflowException(error_msg)

        pg_hook = PostgresHook(postgres_conn_id='postgres_default')

        # Sử dụng UPSERT (INSERT ... ON CONFLICT DO UPDATE)
        # Cột 'status' được giả định là cột bạn muốn chèn/cập nhật trạng thái.
        # Đảm bảo bạn có UNIQUE CONSTRAINT trên (labcode, barcode) trong bảng bio.labsession
        sql_query = """
            UPDATE public.lab_sessions AS ls
            SET metadata_status = %s,
                updated_at = NOW()
            FROM public.labcode_lab_sessions AS lls
            WHERE ls.id = lls.lab_session_id
              AND lls.labcode = %s;
        """
        
        # Chuẩn bị dữ liệu để chèn/cập nhật
        data_to_update = (True, labcode)

        logger.info(f"Updating PostgreSQL metadata status for Labcode='{labcode}', Barcode='{barcode}'.")
        logger.debug(f"SQL Query: {sql_query}")
        logger.debug(f"Data: {data_to_update}")

        try:
            # Thực thi truy vấn INSERT/UPDATE
            # Sử dụng run() cho các truy vấn không trả về kết quả
            pg_hook.run(sql_query, parameters=data_to_update)
            
            logger.info(f"✅ Successfully inserted/updated PostgreSQL metadata status for Labcode={labcode}, Barcode={barcode}.")
            return params_from_upstream # Truyền params gốc xuống các task tiếp theo

        except Exception as e:
            logger.error(f"Error inserting/updating PostgreSQL metadata status: {e}", exc_info=True)
            raise AirflowException(f"Failed to insert/update metadata status for {labcode}/{barcode}. Error: {e}")

    # --- ĐỊNH NGHĨA LUỒNG CHẠY CỦA DAG ---
    folder_path = start_and_cleanup_task()
    downloaded_folder = download_files_from_s3(folder_path)
    
    raw_data = extract_and_merge_data_task(downloaded_folder)
    transformed_data = transform_data_task(raw_data)
    
    # Task load vào ClickHouse chạy sau khi transform xong
    load_op = load_to_clickhouse_task(transformed_data)
    insert_postgres_metadata_status_task = insert_postgres_metadata_status(load_op) 
    @task
    def load_to_message_queue_task(data):
        """Gửi dữ liệu đã biến đổi vào message queue (RabbitMQ)."""
        import pika
        import json
        import os
        logger.info("Starting to send data to RabbitMQ message queue.")
        rabbitmq_host = os.getenv("AIRFLOW_VAR_RABBITMQ_HOST")
        rabbitmq_port = int(os.getenv("AIRFLOW_VAR_RABBITMQ_PORT", "5672"))
        rabbitmq_user = os.getenv("AIRFLOW_VAR_RABBITMQ_USER")
        rabbitmq_password = os.getenv("AIRFLOW_VAR_RABBITMQ_PASSWORD")
        rabbitmq_queue = os.getenv("AIRFLOW_VAR_RABBITMQ_QUEUE_NAME")
        if not all([rabbitmq_host, rabbitmq_user, rabbitmq_password, rabbitmq_queue]):
            logger.error("RabbitMQ connection parameters are not fully configured.")
            raise ValueError("RabbitMQ connection parameters are missing.")
        credentials = pika.PlainCredentials(rabbitmq_user, rabbitmq_password)
        parameters = pika.ConnectionParameters(host=rabbitmq_host, port=rabbitmq_port, credentials=credentials)
        try:
            connection = pika.BlockingConnection(parameters)
            channel = connection.channel()
            channel.queue_declare(queue=rabbitmq_queue, durable=True)
            logger.info(f"Sent message  '{data}'.")
            data = {
                "labcode": data.get('labcode'),
                "barcode": data.get('barcode'),
                "event_type": "metadata_extracted",
                "timestamp": datetime.utcnow().isoformat()
            }
            message_body = json.dumps(data, default=str, ensure_ascii=False)
            channel.basic_publish(
                exchange='',
                routing_key=rabbitmq_queue,
                body=message_body,
                properties=pika.BasicProperties(
                    delivery_mode=2,  # make message persistent
                )
            )
            connection.close()
            logger.info(f"Sent message to RabbitMQ queue '{rabbitmq_queue}'.")
        except Exception as e:
            logger.error(f"Failed to send message to RabbitMQ: {e}")
            raise

    # Task gửi dữ liệu vào message queue chạy sau khi transform xong
    # mq_op = load_to_message_queue_task(transformed_data)

    # Task cập nhật VectorDB có thể chạy song song, chỉ cần download xong
    # và nên chạy sau khi load vào clickhouse để có dữ liệu mới nhất
    # update_vec_op = update_vector_db_task(downloaded_folder)

    # Cả ba nhánh phải hoàn thành trước khi kết thúc
    # [mq_op, load_op, update_vec_op,insert_postgres_metadata_status_task] >> end_task()
    # [mq_op, update_vec_op] >> end_task()


# Khởi tạo DAG
s3_processing_dag()