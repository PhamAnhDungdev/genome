# data_processor.py

# import fitz  # PyMuPDF
# import re
# import json
# from pathlib import Path
# from difflib import SequenceMatcher
# from typing import List, Dict, Any, Optional
# from loguru import logger
# import sys
# # Cấu hình logging
# logger.remove()

# # Cấu hình định dạng log chi tiết với màu sắc
# # Ví dụ: Màu xanh cho thời gian, màu theo mức log cho Level, màu cyan cho message
# fmt = (
#     "<green>{time:YYYY-MM-DD HH:mm:ss,SSS}</green> | "
#     "<level>{level: <8}</level> | "
#     "<cyan>{message}</cyan>"
# )

# # Thêm handler in ra stdout có màu
# logger.add(sys.stdout, format=fmt, colorize=True)
# # --- Các hằng số được chuyển từ Notebook ---
# VIETNAMESE_TITLE_PATTERNS = [
#     "KẾT QUẢ XÉT NGHIỆM TIỀN SINH KHÔNG XÂM LẤN",
#     "PHỤ LỤC KẾT QUẢ XÉT NGHIỆM SÀNG LỌC",
#     "KẾT QUẢ PHÂN TÍCH ĐỘT BIẾN GEN",
#     "KẾT QUẢ PHÂN TÍCH BẤT THƯỜNG NHIỄM SẮC THỂ",
#     "KẾT QUẢ PHÂN TÍCH GEN BỆNH THỂ ẨN",
#     "PHỤ LỤC KHUYẾN NGHỊ LIỆU PHÁP ĐIỀU TRỊ TRÚNG ĐÍCH",
#     "TẦM SOÁT NGUY CƠ UNG THƯ VÚ - BUỒNG TRỨNG DI TRUYỀN",
# ]

# KEY_TRANSLATION_MAP = {
#     "Mã hồ sơ": "record_id",
#     "Lab Code": "lab_code",
#     "Họ tên": "full_name",
#     "Ngày sinh": "date_of_birth",
#     "Năm sinh": "year_of_birth",
#     "Giới tính": "gender",
#     "Điện thoại": "phone_number",
#     "Số điện thoại": "phone_number",  
#     "Tuần thai": "gestational_age",
#     "Đa thai hoặc đa thai tiêu biến": "multiple_pregnancy_or_vanishing_twin",
#     "Song thai hoặc song thai tiêu biến": "twin_pregnancy_or_vanishing_twin",
#     "Ngày nhận mẫu": "sample_received_date",
#     "Ngày trả KQ": "result_date",
#     "Nơi thu mẫu": "sample_collection_location",
#     "BSCĐ": "doctor_in_charge",
#     "Thông tin lâm sàng": "clinical_information",
#     "Địa chỉ": "address",
#     "Mã bệnh nhân": "patient_id",
# }

# # --- Các hàm tiện ích ---

# def _fuzzy_ratio(a: str, b: str) -> float:
#     """Tính toán tỷ lệ tương đồng mờ giữa hai chuỗi."""
#     return SequenceMatcher(None, a, b).ratio()

# def _normalize_text(text: str) -> str:
#     """Chuẩn hóa văn bản bằng cách xóa khoảng trắng thừa và chuyển thành chữ thường."""
#     return re.sub(r'\s+', ' ', text.replace('\n', ' ').strip()).lower()

# # --- Các hàm trích xuất dữ liệu từ PDF ---

# def _extract_kv_from_words_list(words: List[tuple]) -> Dict[str, str]:
#     """
#     Trích xuất các cặp key-value từ danh sách các 'word' của PyMuPDF.
#     Logic tìm kiếm dấu ':' và ghép các từ trên cùng một dòng.
#     """
#     key_value_pairs = {}
#     for i, word_tuple in enumerate(words):
#         text = word_tuple[4]
#         if ":" not in text:
#             continue

#         # Bỏ qua nếu ':' ở đầu hoặc cuối danh sách
#         if i == 0 or i == len(words) - 1:
#             continue

#         # Xác định key (các từ trước dấu ':')
#         key_tokens = []
#         # Tọa độ và số block/line của từ trước đó
#         prev_word_info = words[i-1]
#         prev_line_no = prev_word_info[6]
#         prev_block_no = prev_word_info[5]
        
#         j = i - 1
#         # Lùi lại để thu thập các từ thuộc cùng dòng và block
#         while j >= 0 and words[j][6] == prev_line_no and words[j][5] == prev_block_no:
#             key_tokens.append(words[j][4])
#             j -= 1
#         key_tokens.reverse()
#         key = ' '.join(key_tokens).strip()

#         # Xác định value (các từ sau dấu ':')
#         value_tokens = []
#         # Tọa độ và số block/line của từ sau đó
#         next_word_info = words[i+1]
#         next_line_no = next_word_info[6]
#         next_block_no = next_word_info[5]

#         k = i + 1
#         while k < len(words) and words[k][6] == next_line_no and words[k][5] == next_block_no:
#             value_tokens.append(words[k][4])
#             k += 1
        
#         value = ' '.join(value_tokens).strip()

#         if key and value:
#             key_value_pairs[key] = value

#     return key_value_pairs

# def _extract_title_from_pdf(pdf_path: Path, fuzzy_threshold: float = 0.9) -> Optional[str]:
#     """Trích xuất tiêu đề được định nghĩa trước từ file PDF."""
#     try:
#         with fitz.open(pdf_path) as doc:
#             for page in doc:
#                 blocks = page.get_text("blocks", sort=True)
#                 for block in blocks:
#                     candidate_text = block[4]
#                     normalized_candidate = _normalize_text(candidate_text)
#                     for pattern in VIETNAMESE_TITLE_PATTERNS:
#                         normalized_pattern = _normalize_text(pattern)
#                         similarity = _fuzzy_ratio(normalized_pattern, normalized_candidate)
#                         if similarity >= fuzzy_threshold or normalized_pattern in normalized_candidate:
#                             return pattern # Trả về tiêu đề gốc, chưa chuẩn hóa
#     except Exception as e:
#         logger.error(f"Error extracting title from {pdf_path.name}: {e}")
#     return None

# def _process_single_pdf(pdf_path: Path) -> Dict[str, Any]:
#     """Xử lý một file PDF duy nhất để trích xuất KV, tiêu đề và các thông tin khác."""
#     logger.info(f"Processing PDF: {pdf_path.name}")
    
#     extracted_data = {}
#     all_words = []
#     try:
#         with fitz.open(pdf_path) as doc:
#             for page in doc:
#                 all_words.extend(page.get_text("words", sort=True))
        
#         # Trích xuất key-value
#         kv_pairs = _extract_kv_from_words_list(all_words)
        
#         # Dịch key sang tiếng Anh
#         translated_kv = {KEY_TRANSLATION_MAP.get(k, k): v for k, v in kv_pairs.items()}
#         extracted_data.update(translated_kv)
        
#         # Trích xuất tiêu đề
#         title = _extract_title_from_pdf(pdf_path)
#         if title:
#             extracted_data["report_title"] = title
            
#     except Exception as e:
#         logger.error(f"Failed to process PDF {pdf_path.name}: {e}")

#     return extracted_data


# # --- Hàm tổng hợp dữ liệu ---

# def _aggregate_data(
#     pdf_reports_data: List[Dict[str, Any]], 
#     doctor_order_data: Dict[str, Any]
# ) -> Dict[str, Any]:
#     """
#     Tổng hợp dữ liệu từ các báo cáo PDF và phiếu chỉ định của bác sĩ vào cấu trúc JSON cuối cùng.
#     """
#     # Bước 1: Gộp tất cả dữ liệu lại, ưu tiên phiếu chỉ định
#     merged_data = {}
#     # Gộp dữ liệu từ tất cả các file PDF
#     for report in pdf_reports_data:
#         merged_data.update(report)
    
#     # Ghi đè bằng dữ liệu từ phiếu chỉ định (được coi là "nguồn chân lý")
#     merged_data.update(doctor_order_data)

#     # Bước 2: Phân loại dữ liệu vào cấu trúc cuối cùng
#     citizen_id = merged_data.get("citizen_identification")
#     if citizen_id is not None:
#         citizen_id = str(citizen_id)
#     patient_info = {
#         "citizen_identification": citizen_id,
#         "full_name": merged_data.get("full_name"),
#         "date_of_birth": merged_data.get("date_of_birth") or merged_data.get("year_of_birth"),
#         "gender": merged_data.get("gender"),
#         "address": merged_data.get("address"),
#         "age": merged_data.get("age"),
#     }
    
#     doctor_order = {
#         "document_type": merged_data.get("document_type") or merged_data.get("order_sheet"),
#         "order_id": merged_data.get("order_id"),
#         "order_date": merged_data.get("exam_date"),
#         "order_time": merged_data.get("order_time") or merged_data.get("sample_time"),
#     }
    
#     # Tạo report_info từ danh sách các file PDF đã xử lý
#     # Chỉ lấy một vài trường quan trọng cho mỗi báo cáo
#     report_info = []
#     for report_data in pdf_reports_data:
#         info = {
#             "report_title": report_data.get("report_title"),
#             "result_date": report_data.get("result_date"),
#             "lab_code": report_data.get("lab_code"),
#             # Thêm các trường khác dành riêng cho báo cáo nếu cần
#             "gestational_age": report_data.get("gestational_age"),
#             "record_id": report_data.get("record_id"),
#         }
#         # Loại bỏ các key có giá trị None
#         report_info.append({k: v for k, v in info.items() if v is not None})


#     # Bước 3: Dọn dẹp các giá trị None và tạo đối tượng JSON cuối cùng
#     final_json = {
#         "patient_info": {k: v for k, v in patient_info.items() if v is not None},
#         "doctor_order": {k: v for k, v in doctor_order.items() if v is not None},
#         "report_info": report_info,
#     }
    
#     return final_json


# # --- Hàm chính điều phối ---

# def process_and_aggregate_files(directory: Path) -> Dict[str, Any]:
#     """
#     Hàm chính để điều phối việc đọc, xử lý và tổng hợp tất cả các file trong một thư mục.
#     """
#     logger.info(f"Starting data processing in directory: {directory}")
    
#     pdf_files = list(directory.rglob("*.pdf"))
#     json_files = list(directory.rglob("*.json"))
    
#     # Xử lý các file PDF
#     all_pdf_data = [_process_single_pdf(pdf) for pdf in pdf_files]
    
#     # Xử lý file JSON (giả định chỉ có một file phiếu chỉ định)
#     doctor_order_data = {}
#     if json_files:
#         # Lấy file JSON đầu tiên tìm thấy
#         json_file_path = json_files[0]
#         try:
#             with open(json_file_path, "r", encoding="utf-8") as f:
#                 doctor_order_data = json.load(f)
#             logger.info(f"Loaded doctor order from: {json_file_path.name}")
#         except Exception as e:
#             logger.error(f"Failed to load or parse JSON {json_file_path.name}: {e}")
#     else:
#         logger.warning("No doctor order JSON file found in the directory.")
        
#     # Tổng hợp tất cả dữ liệu
#     final_result = _aggregate_data(all_pdf_data, doctor_order_data)
    
#     logger.info("Data processing and aggregation complete.")
#     return final_result
