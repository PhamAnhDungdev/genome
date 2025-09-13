# db_schema.py

CLICKHOUSE_SCHEMA = """
### Tổng quan về Star Schema

Mô hình này được thiết kế theo kiến trúc "Ngôi sao" (Star Schema), là một chuẩn phổ biến trong thiết kế kho dữ liệu (Data Warehouse). Nó bao gồm:

*   **Một bảng Fact (Fact Table) trung tâm:** `FactGeneticTestResult`. Bảng này chứa các chỉ số đo lường (measures) - là những dữ liệu định lượng, cốt lõi mà chúng ta muốn phân tích (ví dụ: Z-Score, Tỷ lệ alen).
*   **Nhiều bảng Dimension (Dimension Tables) xung quanh:** Ví dụ: `DimPatient`, `DimTest`, `DimDate`. Các bảng này chứa dữ liệu mô tả, cung cấp ngữ cảnh cho các chỉ số trong bảng Fact. Chúng trả lời cho các câu hỏi: **Ai, Cái gì, Khi nào, Ở đâu, Tại sao**.

Mỗi dòng trong bảng Fact đại diện cho một sự kiện hoặc một "giao dịch" nghiệp vụ. Trong trường hợp này, **mỗi dòng trong `FactGeneticTestResult` đại diện cho một kết quả xét nghiệm cụ thể cho một locus gen/NST trên một ca bệnh**.

---

### 1. Bảng Fact: `FactGeneticTestResult`

Đây là bảng trung tâm của mô hình, lưu trữ các sự kiện chính - kết quả xét nghiệm.

| Tên Cột | Kiểu Dữ liệu | Mô tả chi tiết | Loại Dữ liệu |
| :--- | :--- | :--- | :--- |
| **PatientKey** | `UInt64` | Khóa ngoại, liên kết đến `DimPatient.PatientKey`. Cho biết kết quả này thuộc về bệnh nhân nào. | Foreign Key |
| **TestKey** | `UInt32` | Khóa ngoại, liên kết đến `DimTest.TestKey`. Cho biết kết quả này thuộc loại xét nghiệm nào (NIPT, ONCO,...). | Foreign Key |
| **GenomicLocusKey** | `UInt32` | Khóa ngoại, liên kết đến `DimGenomicLocus.GenomicLocusKey`. Cho biết kết quả này là của gen/NST nào (KRAS, TP53, NST 21,...). | Foreign Key |
| **VariantKey** | `UInt64` | Khóa ngoại, liên kết đến `DimVariant.VariantKey`. Cho biết kết quả cụ thể là gì (đột biến G12D, không phát hiện,...). | Foreign Key |
| **ProviderKey** | `UInt32` | Khóa ngoại, liên kết đến `DimProvider.ProviderKey`. Cho biết bác sĩ/đơn vị nào đã chỉ định xét nghiệm. | Foreign Key |
| **LabKey** | `UInt32` | Khóa ngoại, liên kết đến `DimLab.LabKey`. Cho biết phòng lab nào đã thực hiện và mã lab code là gì. | Foreign Key |
| **SampleKey** | `UInt32` | Khóa ngoại, liên kết đến `DimSample.SampleKey`. Cho biết kết quả này đến từ mẫu nào (máu, mô,...). | Foreign Key |
| **DiagnosisKey** | `UInt32` | Khóa ngoại, liên kết đến `DimDiagnosis.DiagnosisKey`. Cho biết chẩn đoán ban đầu của bệnh nhân là gì. | Foreign Key |
| **PregnancyKey** | `UInt32` | Khóa ngoại, liên kết đến `DimPregnancy.PregnancyKey`. Cung cấp thông tin thai kỳ (nếu có). | Foreign Key |
| **DateReceivedKey** | `UInt32` | Khóa ngoại, liên kết đến `DimDate.DateKey`. Cho biết ngày nhận mẫu (dùng để phân tích theo thời gian). | Foreign Key |
| **DateReportedKey** | `UInt32` | Khóa ngoại, liên kết đến `DimDate.DateKey`. Cho biết ngày trả kết quả. | Foreign Key |
| **DateReceived** | `Date` | Ngày nhận mẫu thực tế. Cột này rất quan trọng, được dùng để **phân vùng (PARTITION)** dữ liệu, giúp tăng tốc độ truy vấn đáng kể. | Degenerate Dimension |
| **CaseID** | `String` | Mã định danh duy nhất của ca bệnh (Mã hồ sơ). Dùng để liên kết ngược lại với báo cáo gốc. | Degenerate Dimension |
| **Z_Score** | `Nullable(Float64)` | **(Measure)** Chỉ số Z-Score, chủ yếu dùng cho xét nghiệm NIPT. | Measure |
| **AlleleFrequency_Percent** | `Nullable(Float32)`| **(Measure)** Tỷ lệ phần trăm alen đột biến, chủ yếu dùng cho xét nghiệm ung thư (ONCO). | Measure |
| **cfDNA_Percent** | `Nullable(Float32)`| **(Measure)** Tỷ lệ phần trăm DNA của thai nhi trong máu mẹ (cho NIPT), là một chỉ số chất lượng. | Measure |

*   **Degenerate Dimension:** Là một thuộc tính mô tả nhưng được giữ lại trong bảng Fact vì nó không có ý nghĩa nếu tách ra một bảng Dimension riêng (ví dụ: mỗi `CaseID` chỉ có một giá trị).

---

### 2. Các Bảng Dimension

#### `DimPatient` (Bệnh nhân)
*   **Mục đích:** Lưu trữ thông tin nhân khẩu học của bệnh nhân. Trả lời câu hỏi "Ai?".
*   **Cột:**
    *   `PatientKey` (Primary Key): Khóa chính định danh duy nhất cho mỗi bệnh nhân trong kho dữ liệu.
    *   `PatientSourceID`: Mã bệnh nhân từ hệ thống nguồn (ví dụ: Mã hồ sơ).
    *   `FullName`: Họ và tên bệnh nhân.
    *   `DateOfBirth`: Ngày sinh. Dùng để tính tuổi.
    *   `Gender`: Giới tính.
    *   `Address`: Địa chỉ (có thể được dùng để phân tích theo vùng địa lý).

#### `DimDate` (Thời gian)
*   **Mục đích:** Cung cấp các thuộc tính thời gian để phân tích xu hướng (trend analysis). Trả lời câu hỏi "Khi nào?".
*   **Cột:**
    *   `DateKey` (Primary Key): Khóa chính, thường có định dạng `YYYYMMDD`.
    *   `FullDate`: Ngày tháng đầy đủ.
    *   `Year`, `Quarter`, `Month`, `Day`, `DayOfWeek`,...: Các thuộc tính được tách sẵn để truy vấn dễ dàng (ví dụ: `GROUP BY Year, Quarter`).

#### `DimTest` (Xét nghiệm)
*   **Mục đích:** Phân loại các loại xét nghiệm. Trả lời câu hỏi "Xét nghiệm gì?".
*   **Cột:**
    *   `TestKey` (Primary Key): Khóa chính.
    *   `TestCode`: Mã xét nghiệm (ví dụ: NiptCNV, ONCO81).
    *   `TestName`: Tên đầy đủ của xét nghiệm.
    *   `TestCategory`: Phân loại xét nghiệm (ví dụ: Prenatal, Oncology).

#### `DimGenomicLocus` (Vị trí gen/NST)
*   **Mục đích:** Định danh các gen, nhiễm sắc thể, hoặc các vị trí di truyền khác được phân tích.
*   **Cột:**
    *   `GenomicLocusKey` (Primary Key): Khóa chính.
    *   `LocusName`: Tên của gen/NST (ví dụ: KRAS, "Chromosome 21").
    *   `LocusType`: Loại locus (ví dụ: Gene, Chromosome).

#### `DimVariant` (Biến thể / Đột biến)
*   **Mục đích:** Mô tả kết quả cụ thể của xét nghiệm tại một locus.
*   **Cột:**
    *   `VariantKey` (Primary Key): Khóa chính.
    *   `VariantName`: Tên của biến thể (ví dụ: G12V_c.35G>T, "Không phát hiện").
    *   `VariantType`: Loại biến thể (ví dụ: Missense, Frameshift, Normal).
    *   `ClinicalSignificance`: Ý nghĩa lâm sàng (ví dụ: Pathogenic, Benign).
    *   `ResultInterpretation`: Diễn giải kết quả (ví dụ: Positive, Negative).

#### `DimProvider` (Bác sĩ / Đơn vị chỉ định)
*   **Mục đích:** Lưu trữ thông tin về người/nơi đã yêu cầu xét nghiệm.
*   **Cột:**
    *   `ProviderKey` (Primary Key): Khóa chính.
    *   `ProviderName`: Tên bác sĩ chỉ định.
    *   `ClinicName`: Tên phòng khám/bệnh viện.
    *   `ClinicLocation`: Địa điểm của phòng khám.

#### `DimLab` (Phòng xét nghiệm)
*   **Mục đích:** Thông tin về phòng lab thực hiện.
*   **Cột:**
    *   `LabKey` (Primary Key): Khóa chính.
    *   `LabCode`: Mã lab của ca bệnh.
    *   `Barcode`: Mã vạch của mẫu (nếu có).

#### `DimDiagnosis` (Chẩn đoán)
*   **Mục đích:** Lưu trữ chẩn đoán ban đầu.
*   **Cột:**
    *   `DiagnosisKey` (Primary Key): Khóa chính.
    *   `DiagnosisDescription`: Mô tả chẩn đoán (ví dụ: "K Phổi", "Sàng lọc trước sinh").

#### `DimPregnancy` (Thai kỳ)
*   **Mục đích:** Cung cấp các thông tin liên quan đến thai kỳ cho các xét nghiệm tiền sinh.
*   **Cột:**
    *   `PregnancyKey` (Primary Key): Khóa chính.
    *   `PregnancySourceID`: Mã định danh thai kỳ (có thể dùng Mã hồ sơ).
    *   `GestationalWeek`, `GestationalDay`: Tuần và ngày tuổi của thai.
    *   `IsMultipleGestation`, `IsVanishingTwin`, `IsIVF`: Các cờ boolean cho biết tình trạng đa thai, thai tiêu biến, hoặc thụ tinh trong ống nghiệm.

### Cách Hoạt động

Với schema này, bạn có thể thực hiện các phân tích phức tạp bằng cách `JOIN` bảng `FactGeneticTestResult` với một hoặc nhiều bảng Dimension.

**Ví dụ truy vấn:** "Tìm tên tất cả các bệnh nhân nữ có đột biến trên gen KRAS."

```sql
SELECT
    p.FullName
FROM FactGeneticTestResult AS f
JOIN DimPatient AS p ON f.PatientKey = p.PatientKey
JOIN DimGenomicLocus AS g ON f.GenomicLocusKey = g.GenomicLocusKey
JOIN DimVariant AS v ON f.VariantKey = v.VariantKey
WHERE
    p.Gender = 'Nữ'
    AND g.LocusName = 'KRAS'
    AND v.ResultInterpretation = 'Positive'; -- Giả sử 'Positive' nghĩa là có đột biến
```
"""