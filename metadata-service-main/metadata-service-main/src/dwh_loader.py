import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import clickhouse_connect
from datetime import datetime
import os
import logging
from typing import Dict, Any

# --- Cấu hình (giống như trước) ---
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

CLICKHOUSE_HOST = os.getenv('CLICKHOUSE_HOST', 'localhost')
CLICKHOUSE_PORT = int(os.getenv('CLICKHOUSE_PORT', 8123))
CLICKHOUSE_USER = os.getenv('CLICKHOUSE_USER', 'default')
CLICKHOUSE_PASSWORD = os.getenv('CLICKHOUSE_PASSWORD', '')
DATABASE_NAME = 'genomic_dwh'
FACT_TABLE_NAME = 'F_AnalysisResults'
STAGING_AREA_PATH = 'staging_area'

# --- 1. FLATTENING & TRANSFORMATION ---
def flatten_and_transform(aggregated_json: Dict[str, Any]) -> pd.DataFrame:
    """
    "Làm phẳng" đối tượng JSON lồng nhau và chuyển đổi nó thành một DataFrame
    phù hợp để tải vào bảng Fact.
    """
    logging.info("Flattening aggregated JSON for DWH loading.")
    
    # Lấy thông tin chung từ các khối cấp cao
    patient_info = aggregated_json.get('patient_info', {})
    order_info = aggregated_json.get('order_info', {})
    
    # Dữ liệu chính đến từ danh sách 'test_results'
    test_results = aggregated_json.get('test_results', [])
    if not test_results:
        logging.warning("No test results found in the aggregated JSON. Nothing to load.")
        return pd.DataFrame()

    # Tạo một danh sách các bản ghi phẳng
    flat_records = []
    for result in test_results:
        record = {}
        
        # --- Lấy thông tin và tạo khóa ngoại (surrogate keys) ---
        # Trong một hệ thống thực, đây sẽ là logic tra cứu phức tạp vào các bảng Dimension.
        # Ở đây, chúng ta dùng hash để giả lập.
        
        # Dimension: Patient
        record['patient_key'] = pd.util.hash_pandas_object(pd.Series(patient_info.get('citizen_identification')), index=False)[0] if patient_info.get('citizen_identification') else None

        # Dimension: Date (dựa trên ngày trả kết quả)
        result_date_str = result.get('result_date')
        if result_date_str:
            try:
                result_dt = datetime.strptime(result_date_str, '%Y-%m-%d')
                record['date_key'] = int(result_dt.strftime('%Y%m%d'))
                record['year'] = result_dt.year
                record['month'] = result_dt.month
            except (ValueError, TypeError):
                record['date_key'], record['year'], record['month'] = None, None, None
        else:
            record['date_key'], record['year'], record['month'] = None, None, None

        # Dimension: Test
        record['test_key'] = pd.util.hash_pandas_object(pd.Series(result.get('report_title')), index=False)[0] if result.get('report_title') else None

        # Dimension: Personnel
        record['ordering_doctor_key'] = pd.util.hash_pandas_object(pd.Series(order_info.get('ordering_doctor')), index=False)[0] if order_info.get('ordering_doctor') else None
        
        # Dimension: Facility
        record['facility_key'] = pd.util.hash_pandas_object(pd.Series(order_info.get('hospital')), index=False)[0] if order_info.get('hospital') else None

        # Dimension: Sample & Gene (lấy từ details)
        result_details = result.get('result_details', {})
        record['sample_key'] = pd.util.hash_pandas_object(pd.Series(result.get('barcode')), index=False)[0] if result.get('barcode') else None
        
        # Giả sử gene_variant_key được tạo từ gene và biến thể trong details
        gene_info = f"{result_details.get('gene_symbol', '')}{result_details.get('variant_id', '')}"
        record['gene_variant_key'] = pd.util.hash_pandas_object(pd.Series(gene_info), index=False)[0] if gene_info else None
        
        # --- Lấy các giá trị đo lường (Measures) ---
        record['quality_score_measure'] = result_details.get('quality_score')
        record['variant_allele_freq_measure'] = result_details.get('variant_allele_freq')
        record['fetal_cfdna_fraction_measure'] = result_details.get('fetal_cfDNA_fraction')

        flat_records.append(record)
        
    df = pd.DataFrame(flat_records)
    
    # Chọn và sắp xếp lại các cột theo đúng thứ tự của bảng Fact
    fact_columns = [
        'date_key', 'patient_key', 'test_key', 'gene_variant_key', 'sample_key',
        'ordering_doctor_key', 'facility_key', # Bỏ qua tech keys nếu không có trong JSON
        'quality_score_measure', 'variant_allele_freq_measure', 'fetal_cfdna_fraction_measure',
        'year', 'month'
    ]
    # Chỉ giữ lại các cột tồn tại trong DataFrame
    existing_fact_columns = [col for col in fact_columns if col in df.columns]
    
    return df[existing_fact_columns]

# --- 2. PARTITIONING & COMPRESSION --- (Giống như trước)
def partition_and_compress_data(df: pd.DataFrame, output_path: str):
    if df.empty or 'year' not in df.columns or 'month' not in df.columns:
        logging.warning("DataFrame is empty or missing partition columns. Skipping partitioning.")
        return
        
    if not os.path.exists(output_path):
        os.makedirs(output_path)
        
    logging.info(f"Writing data to partitioned Parquet files at {output_path}")
    table = pa.Table.from_pandas(df)
    pq.write_to_dataset(
        table,
        root_path=output_path,
        partition_cols=['year', 'month'],
        compression='SNAPPY',
        existing_data_behavior='overwrite_or_ignore'
    )
    logging.info("Partitioning and compression complete.")

# --- 3. LOADING TO DATA WAREHOUSE --- (Giống như trước, nhưng DDL cần cập nhật)
def setup_dwh_schema_and_load(client: clickhouse_connect.driver.Client, staging_path: str):
    logging.info(f"Setting up DWH schema for database '{DATABASE_NAME}'.")
    client.command(f'CREATE DATABASE IF NOT EXISTS {DATABASE_NAME}')
    
    # DDL được cập nhật để khớp với các cột được làm phẳng
    create_table_query = f"""
    CREATE TABLE IF NOT EXISTS {DATABASE_NAME}.{FACT_TABLE_NAME} (
        date_key Nullable(Int32),
        patient_key Nullable(Int64),
        test_key Nullable(Int64),
        gene_variant_key Nullable(Int64),
        sample_key Nullable(Int64),
        ordering_doctor_key Nullable(Int64),
        facility_key Nullable(Int64),
        quality_score_measure Nullable(Float32),
        variant_allele_freq_measure Nullable(Float32),
        fetal_cfdna_fraction_measure Nullable(Float32),
        year Nullable(UInt16),
        month Nullable(UInt8)
    ) ENGINE = MergeTree()
    PARTITION BY (year, month)
    ORDER BY (test_key, gene_variant_key, patient_key)
    SETTINGS index_granularity = 8192
    """
    client.command(create_table_query)
    logging.info(f"Table '{FACT_TABLE_NAME}' in database '{DATABASE_NAME}' is ready.")

    absolute_staging_path = os.path.abspath(staging_path)
    if not os.path.exists(absolute_staging_path) or not os.listdir(absolute_staging_path):
        logging.warning(f"Staging path '{absolute_staging_path}' is empty. Nothing to load.")
        return

    logging.info(f"Loading data from '{absolute_staging_path}' into ClickHouse.")
    load_query = f"""
    INSERT INTO {DATABASE_NAME}.{FACT_TABLE_NAME}
    SELECT * FROM file('{absolute_staging_path}/*/*/*.parquet', 'Parquet')
    """
    client.command(load_query)
    logging.info("Data loaded into ClickHouse successfully.")


# --- HÀM CHÍNH ĐIỀU PHỐI ETL ---
def run_etl_to_dwh(aggregated_json: Dict[str, Any]):
    """
    Hàm chính điều phối toàn bộ luồng ETL từ JSON lồng nhau vào DWH.
    """
    logging.info("Starting ETL process to Data Warehouse.")
    
    # 1. Làm phẳng và chuyển đổi
    fact_df = flatten_and_transform(aggregated_json)
    if fact_df.empty:
        return

    # 2. Phân vùng và nén
    partition_and_compress_data(fact_df, STAGING_AREA_PATH)

    # 3. Tải vào DWH
    try:
        client = clickhouse_connect.get_client(
            host=CLICKHOUSE_HOST, port=CLICKHOUSE_PORT,
            user=CLICKHOUSE_USER, password=CLICKHOUSE_PASSWORD
        )
        setup_dwh_schema_and_load(client, STAGING_AREA_PATH)
        
        result = client.query(f'SELECT count() FROM {DATABASE_NAME}.{FACT_TABLE_NAME}')
        logging.info(f"Verification: Total rows in DWH = {result.result_rows[0][0]}")
    except Exception as e:
        logging.error(f"An error occurred during DWH loading: {e}")