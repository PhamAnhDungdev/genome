# models.py

from pydantic import BaseModel
from typing import List, Optional, Dict, Any

class DownloadBucketRequest(BaseModel):
    bucket_name: str

# --- Extract Entity ---
class ExtractedEntity(BaseModel):
    type: str
    value: str

class ExtractedEntities(BaseModel):
    # LLM sẽ trả về một đối tượng của lớp này, chứa một danh sách các ExtractedEntity
    entities: list[ExtractedEntity]

# --- Models cho Response ---

class PatientInfo(BaseModel):
    citizen_identification: Optional[str] = None
    full_name: Optional[str] = None
    date_of_birth: Optional[str] = None
    gender: Optional[str] = None
    address: Optional[str] = None
    age: Optional[int] = None

class DoctorOrder(BaseModel):
    document_type: Optional[str] = None
    order_id: Optional[str] = None
    order_date: Optional[str] = None
    order_time: Optional[str] = None

class ReportInfo(BaseModel):
    report_title: Optional[str] = None
    result_date: Optional[str] = None
    lab_code: Optional[str] = None
    gestational_age: Optional[str] = None
    record_id: Optional[str] = None

class AggregatedDataResponse(BaseModel):
    patient_info: PatientInfo
    doctor_order: DoctorOrder
    report_info: List[ReportInfo]