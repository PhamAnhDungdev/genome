# Giải thích pipeline Sarek

## Tổng quan
Pipeline Sarek là một chuỗi các bước tự động để phân tích dữ liệu di truyền (DNA) từ các file thô (FASTQ/BAM) đến kết quả cuối cùng là các biến thể di truyền (variant) đã được kiểm tra chất lượng và chú thích. Pipeline này giúp các nhà khoa học sinh học tìm ra các điểm khác biệt trong DNA của từng người hoặc giữa các mẫu bệnh/tumor và mẫu bình thường/normal.

Bạn có thể hình dung pipeline này giống như một dây chuyền sản xuất bánh kẹo: nguyên liệu thô (bột, đường, trứng) sẽ đi qua nhiều máy móc (các bước xử lý) để ra thành phẩm (bánh kẹo ngon lành, ở đây là file variant đã QC và annotate).

---

## Đầu vào của pipeline Sarek

### Vì sao thường cần 2 file FASTQ (paired-end)?
- **FASTQ là gì?** Đây là file chứa các đoạn DNA ngắn (reads) được máy giải trình tự đọc ra từ mẫu sinh học.
- **Paired-end là gì?** Máy giải trình tự hiện đại thường đọc mỗi đoạn DNA từ cả hai đầu (giống như đọc một sợi dây từ hai phía), tạo ra 2 file: `fastq_1` (đầu 1) và `fastq_2` (đầu 2).
- **Lợi ích:**
  - Giúp xác định chính xác vị trí của đoạn DNA trên bộ gen (giống như biết cả đầu vào và đầu ra của một đường ống).
  - Tăng độ chính xác khi ráp các đoạn DNA lại với nhau, đặc biệt ở các vùng lặp hoặc phức tạp.
  - Phát hiện các biến thể cấu trúc (structural variants) tốt hơn.
- **Nếu chỉ có 1 file (single-end):** Độ chính xác thấp hơn, khó phát hiện các đoạn lặp hoặc biến thể lớn.

### Các trường dữ liệu đầu vào cần có và lý do:
- **patient_id, sample_name:** Để phân biệt các mẫu khác nhau, tránh nhầm lẫn khi phân tích nhiều người/mẫu.
- **sex (XX/XY):** Một số phân tích cần biết giới tính để so sánh với bộ gen chuẩn tương ứng.
- **status (0=normal, 1=tumor):** Để phân biệt mẫu bệnh và mẫu bình thường, phục vụ phân tích ung thư hoặc bệnh di truyền.
- **lane:** Thông tin về "làn" chạy máy giải trình tự, giúp kiểm soát chất lượng và gộp dữ liệu đúng cách.
- **genome:** Bộ gen tham chiếu (ví dụ: GATK.GRCh38), cần thiết để căn chỉnh và so sánh.
- **fastq_1_url, fastq_2_url:** Đường dẫn đến file dữ liệu thô.
- **email:** Để gửi thông báo khi phân tích xong (tùy chọn).

---

## Các bước chính trong pipeline (chi tiết)

### 1. Kiểm tra chất lượng dữ liệu đầu vào (FASTQC)
- **Đầu vào:** File FASTQ (thường là 2 file paired-end)
- **Đầu ra:** Báo cáo chất lượng (file .html, .zip)
- **Quá trình:**
  - FASTQC kiểm tra các chỉ số như: độ dài reads, tỉ lệ base (A/T/G/C), chất lượng từng vị trí, tỉ lệ đoạn lặp, adapter contamination...
  - Nếu phát hiện vấn đề (ví dụ: nhiều đoạn chất lượng thấp ở cuối reads), sẽ cảnh báo.
- **Ví dụ:** Nếu bạn làm bánh mà bột bị mốc, bước này sẽ phát hiện ra trước khi làm tiếp.
- **So sánh:** Nếu bỏ qua, các lỗi nhỏ sẽ tích tụ và làm hỏng kết quả cuối cùng.

### 2. Cắt tỉa/chỉnh sửa dữ liệu đầu vào (FASTP)
- **Đầu vào:** File FASTQ
- **Đầu ra:** File FASTQ đã được cắt tỉa (loại bỏ đoạn kém chất lượng)
- **Quá trình:**
  - FASTP tự động cắt bỏ các đoạn đầu/cuối có chất lượng thấp, loại bỏ adapter (đoạn DNA nhân tạo dính vào khi chuẩn bị mẫu).
  - Có thể lọc bỏ các reads quá ngắn hoặc chứa nhiều base không xác định (N).
- **Ví dụ:** Như loại bỏ phần vỏ trứng vỡ hoặc trứng hỏng trước khi trộn bột.
- **So sánh:** Nếu không cắt tỉa, các đoạn lỗi sẽ làm giảm chất lượng căn chỉnh và gọi biến thể.

### 3. (Optional) Xử lý UMI (Unique Molecular Identifier)
- **Đầu vào:** File FASTQ có UMI (mã định danh phân tử duy nhất, thường dùng trong các thí nghiệm có PCR nhiều vòng)
- **Đầu ra:** File BAM consensus (tổng hợp các reads giống nhau thành 1)
- **Quá trình:**
  - UMI là "mã vạch" dán vào từng phân tử DNA trước khi nhân bản, giúp phân biệt bản gốc và bản sao do PCR.
  - Pipeline sẽ nhóm các reads có cùng UMI lại, tạo ra một bản "tổng hợp" (consensus) để giảm lỗi do PCR.
- **Ví dụ:** Nếu bạn photocopy một tờ giấy 10 lần, UMI giúp biết đâu là bản gốc, đâu là bản sao.
- **So sánh:** Nếu không dùng UMI, có thể nhầm lẫn giữa biến thể thật và lỗi do nhân bản.

### 4. Căn chỉnh (Mapping) vào bộ gen tham chiếu
- **Đầu vào:** File FASTQ đã QC/cắt tỉa
- **Đầu ra:** File BAM (các reads đã được "gắn địa chỉ" trên bộ gen chuẩn)
- **Quá trình:**
  - Sử dụng các phần mềm như BWA-MEM2, DRAGMAP, Sentieon để tìm vị trí tốt nhất của từng đoạn DNA trên bộ gen người.
  - Paired-end giúp xác định chính xác hơn nhờ biết khoảng cách giữa 2 đầu reads.
- **Ví dụ:** Như ráp các mảnh ghép vào bản đồ lớn, biết cả đầu và cuối giúp ráp đúng vị trí.
- **So sánh:** Nếu chỉ dùng single-end hoặc không mapping, không thể xác định vị trí biến thể trên bộ gen.

### 5. Loại bỏ đoạn trùng lặp (MarkDuplicates)
- **Đầu vào:** File BAM
- **Đầu ra:** File CRAM/BAM đã loại bỏ trùng lặp
- **Quá trình:**
  - Các reads trùng lặp (do PCR hoặc lỗi kỹ thuật) sẽ bị đánh dấu hoặc loại bỏ.
  - Chỉ giữ lại một bản đại diện cho mỗi đoạn DNA gốc.
- **Ví dụ:** Nếu bạn có 10 bản in giống hệt nhau, chỉ giữ lại 1 bản để đếm số lượng chính xác.
- **So sánh:** Nếu không loại bỏ, sẽ tưởng rằng đoạn DNA đó xuất hiện nhiều lần, gây sai lệch khi tính toán tần suất biến thể.

### 6. Hiệu chỉnh chất lượng base (Base Quality Score Recalibration - BQSR)
- **Đầu vào:** File CRAM/BAM đã loại trùng lặp
- **Đầu ra:** File CRAM/BAM đã hiệu chỉnh chất lượng
- **Quá trình:**
  - Máy giải trình tự có thể chấm điểm chất lượng base chưa chính xác do nhiều yếu tố (vị trí trên reads, loại máy, batch...).
  - BQSR dùng các tập dữ liệu biến thể đã biết (known sites) để "học" và sửa lại điểm chất lượng cho từng base.
- **Ví dụ:** Như kiểm tra lại điểm số của học sinh dựa trên đáp án chuẩn, sửa lại nếu chấm sai.
- **So sánh:** Nếu không hiệu chỉnh, các lỗi hệ thống sẽ làm giảm độ tin cậy của kết quả gọi biến thể.

### 7. Gọi biến thể (Variant Calling)
- **Đầu vào:** File CRAM/BAM đã hiệu chỉnh
- **Đầu ra:** File VCF (danh sách các biến thể di truyền)
- **Quá trình:**
  - **DeepVariant:**
    - Chuyển đổi dữ liệu BAM thành các "hình ảnh" (tensor) đại diện cho vùng DNA quanh vị trí nghi ngờ có biến thể.
    - Dùng mạng nơ-ron sâu (Inception V3) để "nhìn" vào các tensor này và quyết định có biến thể hay không.
    - **Tại sao dùng tensor?**: Hình ảnh chứa nhiều thông tin phức tạp (mối quan hệ giữa các reads, chất lượng, base, mapping, v.v.) mà các phương pháp truyền thống khó khai thác hết. Mạng nơ-ron có thể học các mẫu phức tạp này tốt hơn so với các thuật toán dựa trên quy tắc.
    - **Ví dụ:** Như bác sĩ xem phim X-quang để phát hiện bệnh, thay vì chỉ nhìn từng con số riêng lẻ.
  - **FreeBayes:**
    - Dùng mô hình xác suất Bayes để tính toán khả năng xuất hiện biến thể dựa trên dữ liệu reads, chất lượng base, tần suất quan sát, v.v.
    - Không dùng mạng nơ-ron mà dựa vào thống kê truyền thống.
    - **Ví dụ:** Như thầy bói dùng xác suất để dự đoán thời tiết dựa trên các dấu hiệu quan sát được.
  - **So sánh:**
    - DeepVariant mạnh ở các vùng phức tạp, tận dụng sức mạnh AI, nhưng cần nhiều tài nguyên tính toán.
    - FreeBayes nhanh hơn, dễ kiểm soát, phù hợp cho các phân tích quy mô lớn hoặc cần giải thích rõ ràng.
    - Sarek cho phép chạy nhiều tool song song để tận dụng ưu điểm của từng phương pháp.

### 8. Kiểm tra chất lượng file biến thể (VCF QC)
- **Đầu vào:** File VCF
- **Đầu ra:** Báo cáo QC (thống kê, tỉ lệ biến thể, v.v.)
- **Quá trình:**
  - Dùng bcftools/vcftools để tính toán các chỉ số: số lượng biến thể, tỉ lệ loại biến thể (SNP, indel), tỉ lệ chuyển vị (Ts/Tv), tỉ lệ lọc, v.v.
  - Phát hiện các vấn đề như: quá nhiều biến thể bất thường, tỉ lệ lỗi cao, v.v.
- **Ví dụ:** Như kiểm tra thành phẩm bánh kẹo: đếm số lượng, kiểm tra chất lượng từng viên.
- **So sánh:** Nếu không QC, có thể bỏ sót lỗi hoặc chấp nhận kết quả không đáng tin cậy.

### 9. Chú thích biến thể (Annotation)
- **Đầu vào:** File VCF
- **Đầu ra:** File VCF đã chú thích (thêm thông tin về từng biến thể)
- **Quá trình:**
  - Dùng các phần mềm như VEP, SnpEff, bcftools để tra cứu từng biến thể: nằm ở gene nào, có gây bệnh không, đã từng được ghi nhận chưa, v.v.
  - Thêm các trường thông tin vào file VCF để người dùng dễ tra cứu và phân tích tiếp.
- **Ví dụ:** Như ghi chú trên từng viên kẹo: vị gì, thành phần gì, có gây dị ứng không.
- **So sánh:** Nếu không annotate, bạn chỉ có "tọa độ" biến thể mà không biết ý nghĩa sinh học của nó.

### 10. Tổng hợp báo cáo (MultiQC)
- **Đầu vào:** Tất cả các báo cáo QC từ các bước trước
- **Đầu ra:** File HTML tổng hợp (multiqc_report.html)
- **Quá trình:**
  - MultiQC tự động gom tất cả các báo cáo lại thành một file duy nhất, trình bày trực quan, dễ theo dõi.
  - Giúp phát hiện nhanh các vấn đề ở bất kỳ bước nào trong pipeline.
- **Ví dụ:** Như bảng tổng kết chất lượng sản phẩm cuối cùng của cả dây chuyền sản xuất.
- **So sánh:** Nếu không có MultiQC, bạn phải mở từng file báo cáo riêng lẻ rất mất thời gian và dễ bỏ sót lỗi.

---

## Tóm tắt pipeline Sarek
1. **Kiểm tra nguyên liệu** (FASTQC)
2. **Cắt bỏ phần hỏng** (FASTP)
3. **Gộp các bản sao giống nhau** (UMI consensus)
4. **Ráp các mảnh vào bản đồ** (Mapping)
5. **Loại bỏ bản trùng** (MarkDuplicates)
6. **Chỉnh lại điểm chất lượng** (BQSR)
7. **Tìm điểm khác biệt** (Variant Calling)
8. **Kiểm tra lại thành phẩm** (VCF QC)
9. **Ghi chú ý nghĩa từng điểm** (Annotation)
10. **Tổng hợp báo cáo** (MultiQC)

---

## Vì sao Sarek tối ưu hơn?
- **Tự động hóa toàn bộ quy trình**: Không cần làm thủ công từng bước.
- **Chạy song song nhiều phần mềm**: Tăng độ tin cậy, giảm sai sót.
- **Kiểm tra chất lượng ở mọi bước**: Giúp phát hiện lỗi sớm.
- **Dễ dàng mở rộng, tùy chỉnh**: Có thể thêm/bớt bước tùy ý.
- **Tích hợp báo cáo tổng hợp**: Dễ dàng theo dõi toàn bộ pipeline.

---

## Kết luận
Pipeline Sarek giống như một dây chuyền sản xuất thông minh, giúp bạn biến dữ liệu DNA thô thành kết quả phân tích biến thể di truyền một cách tự động, chính xác và dễ kiểm soát. Dù bạn là người mới, chỉ cần hiểu từng bước như trên là có thể hình dung được toàn bộ quy trình! 