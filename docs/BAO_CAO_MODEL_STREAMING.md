# Đánh giá: chạy model sentiment trong luồng streaming và tổng hợp theo cửa sổ thời gian

## 1. Câu hỏi cần trả lời

Có nên đưa model sentiment vào **ngay trong luồng Spark Structured Streaming**, chấm từng review rồi tổng hợp theo cửa sổ thời gian để hiển thị realtime không? Nếu có thì nên dùng model nào, độ trễ bao nhiêu, và phải đánh đổi những gì?

Theo kiến trúc Kappa của đề tài, việc chạy model và gom cửa sổ nằm ở **speed layer** (vẫn là luồng streaming). Việc ghi kết quả vào Postgres và hiển thị trên dashboard nằm ở **serving layer**.

## 2. Cách làm

**Môi trường:** 1 laptop, CPU i5-10210U (4 nhân / 8 luồng), RAM 7,8 GB, không có GPU. Docker được cấp khoảng 3,7 GB RAM. Spark 3.5.5 chạy standalone với 1 worker (2 core, 2 GB). Kafka có 1 broker, topic 6 partition.

**Dữ liệu:** review thật trên Tiki, chia theo sản phẩm thành 3 tập không trùng sản phẩm:

| Tập | Số review | Dùng để |
|---|---|---|
| train | 100.000 | Train các model ML |
| test | 4.000 | Đo độ chính xác offline |
| stream | 30.000 | Phát vào Kafka khi đo streaming |

Nhãn suy từ số sao: 4–5 sao là tích cực, 1–3 sao là không tích cực.

**Model được so sánh:**
- Deep learning, dùng bản đã train sẵn, không train lại: PhoBERT (wonrax), PhoBERT lượng tử hóa int8, ViSoBERT (5CD-AI), DistilBERT đa ngôn ngữ.
- ML cổ điển, tự train: TF-IDF kết hợp Naive Bayes (NB), Logistic Regression (LR) và Linear SVM. Tham số được dò trên tập validation tách theo sản phẩm. LR có thêm bước làm sạch teencode.

**Cách chạy trong luồng:** Kafka → Spark đọc theo micro-batch → `pandas_udf` chạy model trên executor (mỗi Python worker nạp model một lần) → gom theo cửa sổ 10 giây tính theo thời điểm review vào Kafka → ghi Postgres → dashboard đọc lại.

**Độ trễ** được đo từ lúc producer gửi review vào Kafka đến lúc kết quả đã nằm trong Postgres. Các container dùng chung đồng hồ nên không bị lệch giờ.

## 3. Kết quả

### 3.1. Độ chính xác và tốc độ của từng model (offline, 500 review test, 1 core)

| Model | macro-F1 so với nhãn theo sao | Review/giây trên 1 core | RAM thêm mỗi worker | Thời gian nạp model |
|---|---|---|---|---|
| PhoBERT | 0,839 | 3,2 | khoảng 350 MB | khoảng 100 s |
| PhoBERT int8 | 0,854 | 7,3 | khoảng 590 MB | khoảng 20 s |
| ViSoBERT | 0,826 | 5,1 | – | khoảng 41 s |
| DistilBERT đa ngôn ngữ | 0,652 | 10,2 | – | khoảng 51 s |
| TF-IDF + NB | 0,835 | khoảng 11.100 | khoảng 60 MB | khoảng 1,4 s |
| **TF-IDF + LR** | **0,850** | **khoảng 4.000** | **khoảng 60 MB** | **khoảng 2,5 s** |
| TF-IDF + SVM | 0,829 | khoảng 3.600 | khoảng 70 MB | khoảng 3,1 s |

Độ chính xác của các model gần như ngang nhau. Riêng DistilBERT đa ngôn ngữ kém hẳn. Tốc độ thì chênh nhau khoảng **1.000 lần** giữa nhóm ML và nhóm deep learning.

### 3.2. Độ trễ khi chạy trong luồng (mỗi review đi qua model rồi được gom vào cửa sổ 10 giây)

Đơn vị: giây. "Xử lý" là số review đã ra kết quả trên số review đã gửi.

| Model | Tốc độ gửi | Xử lý | p50 | p95 | p99 |
|---|---|---|---|---|---|
| LR | 2 review/s | 120/120 | 2,1 | 3,7 | 4,2 |
| LR | 10 review/s | 600/600 | 2,4 | 3,4 | 3,9 |
| LR | 50 review/s | 3.000/3.000 | 2,1 | 4,1 | 5,8 |
| LR | 100 review/s | 6.000/6.000 | 2,2 | 4,2 | 5,1 |
| SVM | 100 review/s | 6.000/6.000 | 1,9 | 2,9 | 3,4 |
| NB | 100 review/s | 6.000/6.000 | 2,0 | 3,3 | 3,9 |
| DistilBERT | 5 review/s | 300/300 | 6,7 | 12,9 | 15,2 |
| DistilBERT | 10 review/s | 600/600 | 39,9 | 73,6 | 76,0 |
| PhoBERT int8 | 2 review/s | 120/120 | 13,9 | 29,8 | 32,2 |
| PhoBERT int8 | 5 review/s | 188/300 | 122,1 | 139,0 | 140,5 |
| PhoBERT | 2 review/s | 120/120 | 8,0 | 103,7 | 171,1 |
| ViSoBERT | 2 review/s | 120/120 | 59,8 | 83,0 | 85,4 |

- **Model ML theo kịp 100 review/s**, p99 khoảng 3–5 giây. Độ trễ gần như không đổi khi tăng tốc độ từ 2 lên 100 review/s. Mức sàn khoảng 2 giây là chi phí cố định của mỗi micro-batch (đọc 6 partition Kafka, chuyển dữ liệu sang Python, ghi kết quả), không phải do model.
- **Model deep learning không theo kịp ngay từ 2–10 review/s.** Hàng đợi cứ dài ra nên độ trễ tăng dần lên hàng phút. PhoBERT int8 ở 5 review/s chỉ xử lý được 188/300 review trong thời gian đo, và Python worker bị crash 2 lần, nhiều khả năng do hết RAM.
- Có một điểm bất thường: NB ở 2 review/s có p99 là 41,6 s. Nguyên nhân là hệ thống bị khựng khoảng 20 giây (một batch chỉ 8 review mà mất 18 giây), không phải do model.

### 3.3. Demo chạy liên tục ở 100 review/s (model LR, giao diện web)

| Chỉ số | Kết quả |
|---|---|
| Throughput | khoảng 100 review/s, theo kịp producer |
| Độ trễ p50 / p95 / p99, khi máy không chạy việc khác | khoảng 1,4–2,0 s / 2,0–3,4 s / 2,3–4,0 s |
| Độ trễ p50 / p95, khi máy đang chạy thêm việc khác (train model, trình duyệt) | khoảng 3,3–3,7 s / 6–8 s |
| Mỗi micro-batch | 100–200 review. Đọc Kafka + chạy model mất 0,7–1,6 s, ghi Postgres mất 0,03–0,2 s |
| Mỗi cửa sổ 10 giây | khoảng 1.000 review |
| Tỉ lệ khớp giữa nhãn model và nhãn theo sao (30 s gần nhất) | khoảng 90–91% |

**Thử phản ứng với biến động:** trong 20 giây, cho 70% review gửi đi là review 1–2 sao. Tỉ lệ tích cực theo model giảm từ khoảng 82% xuống khoảng 32% ngay ở cửa sổ đầu tiên của đợt này, rồi trở lại khoảng 82% khi đợt kết thúc. Dashboard thể hiện sự thay đổi chỉ sau vài giây.

**Tỉ lệ tích cực theo model luôn thấp hơn tỉ lệ 4–5 sao khoảng 2–4 điểm %, và mức chênh khá đều.** Lý do:
- Model được train với `class_weight="balanced"`, nên nghiêng về phía phát hiện review chê.
- Có những review 4–5 sao nhưng nội dung phàn nàn.

Trên 30.000 review, có 3,4% review 4–5 sao bị model chấm rất tiêu cực (xác suất tích cực ≤ 0,2), và 4,6% review 1–2 sao bị model chấm rất tích cực (≥ 0,8).

**Một thay đổi cách làm ảnh hưởng nhiều đến độ trễ:** bản đầu tiên chạy thêm một job `groupBy` của Spark để gom cửa sổ trong mỗi batch. Khi đó p50 khoảng 4,1 s và p95 khoảng 7,6 s. Sau khi đổi sang gom trên driver bằng pandas (dữ liệu của batch đã nằm sẵn trên driver), mỗi batch chỉ còn một job Spark và p50 giảm còn khoảng 2 s. Như vậy **số job Spark trong mỗi micro-batch ảnh hưởng đến độ trễ nhiều hơn bản thân model.**

### 3.4. Kích thước cửa sổ ảnh hưởng đến độ ổn định của con số

Sai số ngẫu nhiên của tỉ lệ tích cực, với tỉ lệ thật khoảng 80% và khoảng tin cậy 95%:

| Số review trong một cửa sổ | Sai số |
|---|---|
| 30 | khoảng ±14 điểm % |
| 100 | khoảng ±8 điểm % |
| 1.000 (cửa sổ 10 s ở 100 review/s) | khoảng ±2,5 điểm % |

Độ dài cửa sổ **không làm tăng độ trễ**, vì độ trễ do micro-batch quyết định. Nó chỉ quyết định con số có ổn định hay không. Dao động nhỏ hơn khoảng ±2,5 điểm giữa các cửa sổ chủ yếu là nhiễu ngẫu nhiên. Đợt chê ở mục 3.3 làm tỉ lệ giảm khoảng 50 điểm, vượt xa mức nhiễu.

## 4. Đánh giá trade-off

| Quyết định | Lựa chọn | Được | Mất / phải chấp nhận |
|---|---|---|---|
| Chạy model ở đâu | **Trong luồng Spark** (`pandas_udf`) | Không thêm service. Model chạy song song trên executor và mở rộng theo số worker | Image Spark nặng hơn. Model lỗi thì luồng lỗi theo (giảm thiểu bằng cách đặt model ở query riêng, sau tầng silver) |
| | Service riêng (Flask/FastAPI) | Tách hẳn khỏi Spark, đổi model không cần khởi động lại Spark | Thêm một lần gọi mạng cho mỗi lô, thêm một service phải vận hành. Benchmark cho thấy không cần |
| | Chấm theo lô sau khi lưu | Dùng được model nặng | Mất tính realtime |
| Loại model | **ML cổ điển (LR)** | Nhanh hơn khoảng 1.000 lần, ít RAM, nạp trong 2,5 s, độ chính xác ngang deep learning trên review Tiki | Không hiểu ngữ cảnh sâu: mỉa mai, tiếng lóng, câu không dấu, review vừa khen vừa chê |
| | Deep learning (PhoBERT…) | Hiểu ngữ cảnh tốt hơn | Trên CPU không theo kịp ngay từ 2–10 review/s, tốn 350–600 MB RAM mỗi worker |
| Thứ tự chấm và gom | **Chấm từng review rồi mới gom** | Một câu chê không bị lấn át bởi nhiều câu khen. Kết quả dễ giải thích (tỉ lệ = số review tích cực / tổng) | Phải chấm mọi review |
| | Ghép nhiều review rồi chấm một lần | Ít lần gọi model hơn | Model chỉ đọc được 128–256 token, phần sau bị cắt. Câu chê bị lấn át. Không có kết quả từng review để tra cứu (phương án này không đo, chỉ phân tích) |
| Cột thời gian của cửa sổ | **Thời điểm review vào Kafka** | Không loại nhầm dữ liệu cũ khi phát lại | Không phản ánh thời điểm khách viết review |
| | `created_at` (thời điểm viết) | Đúng nghĩa nghiệp vụ hơn | Review từ nhiều năm trước bị watermark loại vì bị coi là đến muộn |
| Độ dài cửa sổ | 10 s (demo), 1 phút trượt 10 s (pipeline chính) | Đủ review để con số ổn định, vẫn cập nhật nhanh | Cửa sổ càng dài thì phản ứng với biến động càng chậm |
| Nhãn để train và đánh giá | Suy từ số sao | Có sẵn 100 nghìn nhãn, không tốn công gán | Nhãn bị nhiễu. F1 chỉ đo mức khớp với số sao, không phải độ chính xác thật |

## 5. Kết luận

1. **Đưa model vào luồng streaming và tổng hợp theo cửa sổ là phù hợp**, với điều kiện dùng model ML cổ điển. TF-IDF + LR theo kịp 100 review/s với p99 khoảng 4–5 giây. Độ chính xác so với số sao ngang các model deep learning đã thử.
2. **Model deep learning không phù hợp để chạy trong luồng trên phần cứng này**, vì không theo kịp ngay ở vài review/giây. Chỉ nên cân nhắc khi có GPU, hoặc dùng để chấm lại theo lô ngoài giờ.
3. **Nên chấm từng review rồi mới gom theo cửa sổ**, không gom văn bản rồi mới chấm.
4. **Độ trễ chủ yếu nằm ở chi phí cố định của micro-batch** (khoảng 1,5–2 s) và số job Spark trong mỗi batch, không nằm ở model. Muốn giảm độ trễ thì tối ưu số job và số partition trước khi nghĩ đến đổi model.

**Cấu hình đề xuất:** TF-IDF + LR có làm sạch teencode, chạy bằng `pandas_udf`, cửa sổ theo thời điểm vào Kafka, mỗi cửa sổ có ít nhất khoảng 100 review. Luôn hiển thị số review `n` bên cạnh tỉ lệ, và đánh dấu những cửa sổ có `n < 30` là không đáng tin.

## 6. Hạn chế của đánh giá

- Chỉ đo trên **một máy**, Spark có 1 worker 2 core. Kết quả không phản ánh một cluster nhiều máy.
- Mỗi cấu hình streaming chỉ chạy **một lần**, vài phút. Độ trễ thay đổi đáng kể khi máy chạy thêm việc khác (mục 3.3).
- Chưa đo trên 100 review/s.
- Bản demo gom dữ liệu của batch về driver để ghi. Ở tốc độ cao hơn nhiều, driver có thể trở thành nút cổ chai. Pipeline chính nên ghi từ executor và dùng cửa sổ có trạng thái (stateful) của Spark.
- Độ chính xác được đo so với **nhãn suy từ số sao**, vốn bị nhiễu. Đã thử gán nhãn tay 300 review, nhưng chỉ do một người gán (AI) và chưa có người thứ hai kiểm tra chéo. Kết luận model nào tốt hơn cũng thay đổi theo cách tính review "vừa khen vừa chê", nên chưa dùng làm kết quả chính thức.
- Dữ liệu là review lịch sử **được phát lại**. Thời điểm đến pipeline là giả lập, nội dung review là thật.

---
Số liệu gốc: `data/bench/RESULTS.md` (benchmark), `data/bench/offline_results.json`, `docs/DEMO.md` (demo), `data/bench/CHECKPOINT.md`.
