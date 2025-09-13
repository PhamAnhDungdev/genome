from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import List, Dict, Optional
import os
import boto3
from botocore.client import Config
from loguru import logger
from pathlib import Path
from dotenv import load_dotenv
import sys
from models import DownloadBucketRequest, AggregatedDataResponse
# from data_processor import process_and_aggregate_files
import clickhouse_connect
from langchain_chroma import Chroma
from langchain_openai import OpenAIEmbeddings
from llm_core import vn
from schema import ChatCompletionRequest, ChatCompletionResponse, ChatChoice, ChatCompletionMessage, UsageInfo
import time
import uuid
from fastmcp import FastMCP
load_dotenv()
# Cấu hình logging
logger.remove()

CLICKHOUSE_CONFIG = {
    'host': os.getenv('CLICKHOUSE_HOST', 'localhost'),
    'port': os.getenv('CLICKHOUSE_PORT', '18123'),
    'user': os.getenv('CLICKHOUSE_USER', 'default'),
    'password': os.getenv('CLICKHOUSE_PASSWORD', ''),
    "database": os.getenv('CLICKHOUSE_DATABASE', ''),
}
# Cấu hình định dạng log chi tiết với màu sắc
# Ví dụ: Màu xanh cho thời gian, màu theo mức log cho Level, màu cyan cho message
fmt = (
    "<green>{time:YYYY-MM-DD HH:mm:ss,SSS}</green> | "
    "<level>{level: <8}</level> | "
    "<cyan>{message}</cyan>"
)

# Thêm handler in ra stdout có màu
logger.add(sys.stdout, format=fmt, colorize=True)


# Cấu hình S3 Client cho MinIO
# Đảm bảo bạn đã thay thế các giá trị placeholder bằng thông tin MinIO của bạn
s3_client = boto3.client(
    "s3",
    endpoint_url=os.getenv("MINIO_ENDPOINT_URL", "http://localhost:9000"), # Ví dụ: "https://minio.example.com"
    aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minioadmin"),         # Thay thế bằng access key của bạn
    aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"),       # Thay thế bằng secret key của bạn
    config=Config(signature_version='s3v4'),
    region_name=os.getenv("MINIO_REGION", "us-east-1") # MinIO không cần region thật, có thể đặt tạm
)

app = FastAPI()

# Thư mục lưu trữ các file tải về
DOWNLOAD_FOLDER = os.getenv("DOWNLOAD_DIR", "../downloaded_data")
os.makedirs(DOWNLOAD_FOLDER, exist_ok=True)
logger.info(f"Files will be downloaded to: {os.path.abspath(DOWNLOAD_FOLDER)}")
class QueryRequest(BaseModel):
    question: str

# Khai báo biến toàn cục trước
clickhouse_client = None
vector_store = None
sql_chain = None
response_chain = None
# retriever_for_sql_gen và retriever_for_doc_context sẽ được tạo sau

class FilterRequest(BaseModel):
    filters: Dict[str, str]

# @app.on_event("startup") 
# async def startup_event():
#     global clickhouse_client, vector_store, sql_chain, response_chain
#     # Sẽ có 2 loại retriever: một cho liên kết thực thể (chỉ DB), một cho bối cảnh tài liệu (chỉ PDF)
#     # Tuy nhiên, hàm entity_linker cần một retriever chung để nó có thể lọc được.
#     # Nên chúng ta sẽ truyền một retriever chung, và lọc bên trong entity_linker.

#     try:
#         print("Đang kết nối tới ClickHouse...")
#         clickhouse_client = clickhouse_connect.get_client(
#             host=CLICKHOUSE_CONFIG['host'],
#             port=int(CLICKHOUSE_CONFIG['port']),
#             user=CLICKHOUSE_CONFIG['user'],
#             password=CLICKHOUSE_CONFIG['password'],
#             database=CLICKHOUSE_CONFIG['database']
#         )
#         print("Kết nối ClickHouse thành công.")

#         print("Đang tải Vector Store từ ChromaDB...")
#         embeddings = OpenAIEmbeddings()
        
#         # Tải vector_store (không tạo retriever ngay ở đây)
#         # Truyền persist_directory vào Chroma để nó tải dữ liệu đã lưu
#         print(os.getenv("VECTOR_DB_PATH", "chroma_db_hybrid"))
#         vector_store = Chroma(persist_directory=os.getenv("VECTOR_DB_PATH", "chroma_db_hybrid"), embedding_function=embeddings)
#         retriever = vector_store.as_retriever(search_kwargs={"k": 5})
#         # Truyền vector_store trực tiếp vào llm_core, để llm_core tự tạo retriever với filter bên trong.
#         # Điều này cho phép sự linh hoạt hơn trong việc lọc.
#         # sql_chain = create_sql_query_chain(retriever)
#         # response_chain = create_response_generation_chain()
#         print("Tải Vector Store và khởi tạo LangChain chains thành công.")

#     except Exception as e:
#         print(f"Lỗi khởi tạo service: {e}")
#         # Trong thực tế, bạn nên ghi log lỗi chi tiết hơn và có cơ chế thông báo.
#         clickhouse_client = None # Đảm bảo các biến được đặt về None nếu có lỗi

@app.post("/ai_search")
async def ai_search(request: str):
    return str(vn.ask(request,visualize=False))


# @app.post("/v1/chat/completions")
# async def search(request: ChatCompletionRequest):
#     """
#     Endpoint chính nhận câu hỏi và trả về câu trả lời.
#     """
#     if not sql_chain or not clickhouse_client:
#         raise HTTPException(status_code=503, detail="Service chưa sẵn sàng. Lỗi kết nối CSDL hoặc Vector Store.")

#     question = request.messages
#     print(f"\nNhận được câu hỏi mới: '{question}'")

#     try:
#         # Bước 1: Tạo câu lệnh SQL từ LLM
#         # print("--> Bước 1: Đang tạo câu lệnh SQL...")
#         # generated_sql = sql_chain.invoke(str(question))
#         # # Loại bỏ các ký tự không mong muốn (ví dụ: ```sql ... ```)
#         # print(generated_sql)
#         # generated_sql = generated_sql.strip().replace("```sql", "").replace("```", "").strip()
#         # print(f"SQL được tạo: \n{generated_sql}")

#         # # Bước 2: Thực thi câu lệnh SQL trên ClickHouse
#         # print("--> Bước 2: Đang thực thi truy vấn...")
#         # query_result = clickhouse_client.query_df(generated_sql)
#         # print(f"Thực thi thành công, trả về {len(query_result)} dòng.")
        
#         query_result=None
#         if query_result:
#             now = int(time.time())
#             unique_id = f"chatcmpl-{uuid.uuid4().hex}"

#             return ChatCompletionResponse(
#                 id=unique_id,
#                 object="chat.completion",
#                 created=now,
#                 model="gpt-4o",
#                 choices=[
#                     ChatChoice(
#                         index=0,
#                         message=ChatCompletionMessage(
#                             role="assistant",
#                             content="Không tìm thấy dữ liệu nào phù hợp với câu hỏi của bạn."
#                         ),
#                         finish_reason="stop"
#                     )
#                 ],
#                 usage=UsageInfo(
#                     prompt_tokens=12,
#                     completion_tokens=9,
#                     total_tokens=21
#                 ),
#                 service_tier="default",
#                 system_fingerprint="fp_abcdef123456"
#             )

#         # Bước 3: Tạo câu trả lời tự nhiên từ kết quả
#         # print("--> Bước 3: Đang tạo câu trả lời tự nhiên...")
#         # final_answer = response_chain.invoke({
#         #     "question": str(question),
#         #     "sql_results": query_result.to_markdown(index=False) # Chuyển DF thành text dễ đọc
#         # })
#         # print(f"Câu trả lời cuối cùng: {final_answer}")

#         now = int(time.time())
#         unique_id = f"chatcmpl-{uuid.uuid4().hex}"

#         return ChatCompletionResponse(
#             id=unique_id,
#             object="chat.completion",
#             created=now,
#             model="gpt-4o",
#             choices=[
#                 ChatChoice(
#                     index=0,
#                     message=ChatCompletionMessage(
#                         role="assistant",
#                         content="Hello! How can I help you today?"
#                     ),
#                     finish_reason="stop"
#                 )
#             ],
#             usage=UsageInfo(
#                 prompt_tokens=12,
#                 completion_tokens=9,
#                 total_tokens=21
#             ),
#             service_tier="default",
#             system_fingerprint="fp_abcdef123456"
#         )

#     except Exception as e:
#         print(f"Đã xảy ra lỗi trong quá trình xử lý: {e}")
#         raise HTTPException(status_code=500, detail=f"Lỗi hệ thống: {str(e)}")

class TextSearchRequest(BaseModel):
    term: str
    limit: int = 50

# @app.post("/search_text")
# async def search_text(request: TextSearchRequest):
#     """
#     Tìm kiếm keyword trong nhiều bảng dimension (bệnh nhân, gen, variant...).
#     """
#     if not clickhouse_client:
#         raise HTTPException(status_code=503, detail="ClickHouse chưa sẵn sàng.")

#     term = request.term.replace("'", "''")  # escape SQL injection
#     try:
#         sql = f"""
#         SELECT
#             f.CaseID,
#             p.FullName, p.Gender,
#             g.LocusName,
#             v.VariantName,
#             t.TestName,
#             f.Z_Score, f.AlleleFrequency_Percent
#         FROM FactGeneticTestResult f
#         LEFT JOIN DimPatient p ON f.PatientKey = p.PatientKey
#         LEFT JOIN DimGenomicLocus g ON f.GenomicLocusKey = g.GenomicLocusKey
#         LEFT JOIN DimVariant v ON f.VariantKey = v.VariantKey
#         LEFT JOIN DimTest t ON f.TestKey = t.TestKey
#         WHERE
#             p.FullName ILIKE '%{term}%' OR
#             g.LocusName ILIKE '%{term}%' OR
#             v.VariantName ILIKE '%{term}%' OR
#             v.ResultInterpretation ILIKE '%{term}%' OR
#             t.TestName ILIKE '%{term}%'
#         LIMIT {request.limit}
#         """
#         df = clickhouse_client.query_df(sql)
#         if df.empty:
#             return {"message": "Không tìm thấy kết quả."}
#         return {"results": df.to_dict(orient="records")}
#     except Exception as e:
#         logger.exception("Lỗi khi search_text.")
#         raise HTTPException(status_code=500, detail=str(e))


# @app.post("/filter")
# async def filter_data(request: FilterRequest):
#     """
#     Filter API that queries the data warehouse with filter criteria.
#     """
#     if not clickhouse_client:
#         raise HTTPException(status_code=503, detail="Service chưa sẵn sàng. Lỗi kết nối CSDL.")
#     filters = request.filters
#     try:
#         # Build WHERE clause from filters
#         conditions = []
#         for key, value in filters.items():
#             # Simple equality filter, escape single quotes in value
#             safe_value = value.replace("'", "''")
#             conditions.append(f"{key} = '{safe_value}'")
#         where_clause = " AND ".join(conditions) if conditions else "1=1"
#         sql = f"SELECT * FROM datawarehouse_table WHERE {where_clause} LIMIT 100"
#         query_result = clickhouse_client.query_df(sql)
#         if query_result.empty:
#             return {"message": "Không tìm thấy dữ liệu phù hợp với bộ lọc."}
#         return {"results": query_result.to_dict(orient="records")}
#     except Exception as e:
#         raise HTTPException(status_code=500, detail=f"Lỗi khi truy vấn dữ liệu: {str(e)}")

# class FilterAdvancedRequest(BaseModel):
#     gender: Optional[str] = None
#     locus: Optional[str] = None
#     variant_result: Optional[str] = None
#     test_category: Optional[str] = None
#     year: Optional[int] = None
#     filters: Dict[str, str]
#     limit: int = 100

# @app.post("/filter_advanced")
# async def filter_advanced(request: FilterAdvancedRequest):
#     if not clickhouse_client:
#         raise HTTPException(status_code=503, detail="ClickHouse chưa sẵn sàng.")

#     conditions = []
#     if request.gender:
#         conditions.append(f"p.Gender = '{request.gender}'")
#     if request.locus:
#         conditions.append(f"g.LocusName = '{request.locus}'")
#     if request.variant_result:
#         conditions.append(f"v.ResultInterpretation = '{request.variant_result}'")
#     if request.test_category:
#         conditions.append(f"t.TestCategory = '{request.test_category}'")
#     if request.year:
#         conditions.append(f"d.Year = {request.year}")

#     where_clause = " AND ".join(conditions) if conditions else "1=1"

#     sql = f"""
#     SELECT
#         f.CaseID,
#         p.FullName, p.Gender,
#         g.LocusName,
#         v.VariantName,
#         t.TestName,
#         d.FullDate AS ReportedDate,
#         f.Z_Score, f.AlleleFrequency_Percent
#     FROM FactGeneticTestResult f
#     LEFT JOIN DimPatient p ON f.PatientKey = p.PatientKey
#     LEFT JOIN DimGenomicLocus g ON f.GenomicLocusKey = g.GenomicLocusKey
#     LEFT JOIN DimVariant v ON f.VariantKey = v.VariantKey
#     LEFT JOIN DimTest t ON f.TestKey = t.TestKey
#     LEFT JOIN DimDate d ON f.DateReportedKey = d.DateKey
#     WHERE {where_clause}
#     LIMIT {request.limit}
#     """
#     try:
#         df = clickhouse_client.query_df(sql)
#         if df.empty:
#             return {"message": "Không tìm thấy kết quả."}
#         return {"results": df.to_dict(orient="records")}
#     except Exception as e:
#         logger.exception("Lỗi khi filter_advanced.")
#         raise HTTPException(status_code=500, detail=str(e))



# @app.post("/health")
# async def check_health():
#     return {
#         "status": "OK"
#     }

# @app.post("/process_bucket", response_model=AggregatedDataResponse)
# async def s3_download_filtered_bucket(req: DownloadBucketRequest):
#     """
#     Tải xuống tất cả các file .pdf và .json từ một bucket S3/MinIO đã cho.
#     Các file sẽ được lưu vào thư mục cục bộ, giữ nguyên cấu trúc thư mục từ bucket.
#     """
#     bucket_name = req.bucket_name
#     downloaded_files_info = []
#     download_path = Path(DOWNLOAD_FOLDER)

#     # Dọn dẹp thư mục download trước khi bắt đầu
#     for item in download_path.glob('*'):
#         if item.is_file():
#             item.unlink()
            

#     logger.info(f"Attempting to list objects in bucket: {bucket_name}")

#     try:
#         # Sử dụng paginator để xử lý các bucket có nhiều hơn 1000 đối tượng
#         paginator = s3_client.get_paginator('list_objects_v2')
#         pages = paginator.paginate(Bucket=bucket_name)

#         found_files_count = 0
#         for page in pages:
#             if "Contents" in page:
#                 for obj in page["Contents"]:
#                     object_key = obj["Key"]
#                     # Bỏ qua các đối tượng là thư mục (thường kết thúc bằng '/')
#                     if object_key.endswith('/'):
#                         continue

#                     # Lọc theo đuôi file
#                     if object_key.lower().endswith(('.pdf', '.json')):
#                         found_files_count += 1
#                         # Tạo đường dẫn cục bộ, giữ nguyên cấu trúc thư mục từ S3
#                         # Ví dụ: "folder/subfolder/file.pdf" -> "./downloaded_data/folder/subfolder/file.pdf"
#                         local_file_path = os.path.join(DOWNLOAD_FOLDER, object_key)
                        
#                         # Đảm bảo thư mục cha tồn tại
#                         os.makedirs(os.path.dirname(local_file_path), exist_ok=True)

#                         success = await download_from_s3(bucket_name, object_key, local_file_path)
#                         if success:
#                             downloaded_files_info.append({"key": object_key, "saved_to": os.path.abspath(local_file_path)})
#                         else:
#                             # Nếu một file nào đó tải xuống thất bại, ghi log và tiếp tục
#                             # Bạn có thể chọn HTTPException ở đây nếu muốn dừng toàn bộ quá trình
#                             # raise HTTPException(status_code=500, detail=f"Failed to download {object_key}")
#                             logger.error(f"Download failed for: {object_key}")
#                             downloaded_files_info.append({"key": object_key, "status": "failed"})

#         if not found_files_count:
#             raise HTTPException(status_code=404, detail=f"No .pdf or .json files found in bucket '{bucket_name}'.")

#         # return {"downloaded_files": downloaded_files_info}

#     except s3_client.exceptions.NoSuchBucket:
#         logger.error(f"Bucket '{bucket_name}' does not exist.")
#         raise HTTPException(status_code=404, detail=f"Bucket '{bucket_name}' not found.")
#     except Exception as e:
#         logger.exception(f"An error occurred while listing or processing bucket '{bucket_name}': {e}")
#         raise HTTPException(status_code=500, detail=f"Failed to process bucket '{bucket_name}': {e}")
    
#     # --- Bắt đầu xử lý dữ liệu sau khi đã tải về ---
#     logger.info("Download complete. Starting data processing and aggregation.")
#     try:
#         aggregated_result = process_and_aggregate_files(download_path)
#         return aggregated_result
#     except Exception as e:
#         logger.exception("An error occurred during data processing.")
#         raise HTTPException(status_code=500, detail=f"Failed to process data: {e}")

async def download_from_s3(bucket_name: str, object_key: str, download_path: str) -> bool:
    """
    Hàm trợ giúp để tải một file từ S3/MinIO.
    """
    try:
        # Boto3 download_file là blocking, nhưng trong FastAPI context,
        # chúng ta thường muốn non-blocking I/O. Tuy nhiên, với boto3
        # đây là cách tiêu chuẩn. Đối với hiệu suất cao hơn, cân nhắc
        # sử dụng aiobotocore hoặc chạy trong thread pool.
        # Ở đây, tôi để nó như hàm blocking nhưng gọi với `await` (mặc dù không phải async thật sự)
        # để giữ nhất quán với kiểu FastAPI async.
        # Để làm nó thực sự non-blocking, bạn cần dùng `await asyncio.to_thread(s3_client.download_file, ...)`
        # hoặc aiobotocore.
        s3_client.download_file(bucket_name, object_key, download_path)
        logger.info(f"✅ Downloaded: s3://{bucket_name}/{object_key} to {download_path}")
        return True
    except Exception as e:
        logger.error(f"❌ Failed to download s3://{bucket_name}/{object_key}: {e}")
        return False
    
mcp = FastMCP.from_fastapi(app=app)
app.mount("/analytics", mcp_app)

# Ví dụ chạy ứng dụng (dùng Uvicorn)
# uvicorn your_file_name:app --reload --port 8000
if __name__ == "__main__":
    mcp.run(transport="sse",host="127.0.0.1",port=7500)