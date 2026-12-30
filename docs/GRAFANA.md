# Dashboard Grafana

Mở **http://localhost:3000** hoặc
[Tiki / Review Intelligence](http://localhost:3000/d/tiki-sentiment).
Không cần đăng nhập trong cấu hình Docker hiện tại.

Ảnh xem trước: [Tổng quan](images/grafana-preview.png) ·
[Review và cửa sổ Q4](images/grafana-q4-preview.png).
Các ảnh được chụp với dữ liệu giả lập trong database kiểm thử riêng; database
và dashboard kiểm thử đã được dọn sau khi xác minh.

## Khởi động

```powershell
docker compose up -d postgres grafana
```

Grafana tự nạp datasource Postgres và dashboard từ `infra/grafana/`.
Trang chủ là dashboard Review Intelligence, giao diện tối, múi giờ Việt Nam,
tự cập nhật mỗi 5 giây. Dashboard benchmark cũ được giữ tại
[Tiki / Benchmark model](http://localhost:3000/d/tiki-benchmark).

## Sử dụng

- Chọn **Model**, **Sản phẩm** và khoảng thời gian ở phía trên. Có thể chọn
  nhiều giá trị hoặc All. Danh sách sản phẩm hiển thị tối đa 200 sản phẩm có
  nhiều review nhất trong khoảng thời gian và model được chọn.
- Sáu thẻ đầu hiển thị số review tiếp nhận, số đã gán nhãn, tỷ lệ tích cực,
  tỷ lệ lệch số sao, điểm sao trung bình và thời gian kể từ lần ghi gần nhất.
- Biểu đồ so sánh tỷ lệ tích cực của model với tỷ lệ 4–5 sao trên **cùng tập
  review đã gán nhãn**. Biểu đồ phân bố và lưu lượng giữ riêng nhóm chưa gán nhãn.
- Bảng sản phẩm xếp theo tỷ lệ tiêu cực, chỉ xét sản phẩm có ít nhất 5 review
  đã gán nhãn. Bảng review hiển thị tối đa 100 trường hợp lệch mới nhất, kèm
  nội dung và xác suất tích cực để kiểm tra thủ công.
- Phần **Hoạt động cửa sổ streaming · Q4** hiển thị toàn bộ luồng Q4. Phần này
  không áp dụng bộ lọc model/sản phẩm vì bảng cửa sổ không có các chiều đó.
  Hai biểu đồ Q4 vẫn áp dụng khoảng thời gian được chọn; các thẻ Q4 đọc lần
  cập nhật/cửa sổ mới nhất trên toàn bảng.

Các thẻ và biểu đồ chính dùng `tiki_reviews`, ghép tên sản phẩm từ snapshot mới
nhất của `tiki_products`. Thời gian lọc là **ingest_ts** (tiếp nhận Kafka), không
phải ngày khách hàng viết review. Timestamp trong Postgres được lưu theo UTC;
Grafana hiển thị theo giờ Việt Nam.

KPI tổng review đếm trực tiếp từ bảng có khóa `review_id`, **không cộng `n` của
các cửa sổ trượt** vì một review có thể xuất hiện trong nhiều cửa sổ.
Tỷ lệ trên mẫu rỗng hiển thị dấu `—`, không giả định là 0%.
Cờ lệch số sao là tín hiệu kiểm tra; nó không phải thước đo độ chính xác của model.

## Khi chưa có dữ liệu

Q1/Q2 ghi vào Delta Lake, chưa ghi vào các bảng serving của dashboard.
Phần review cần Q3 ghi `tiki_reviews`; phần cửa sổ cần Q4 ghi `live_sentiment`.
Do đó dashboard có thể kết nối thành công nhưng vẫn hiển thị 0 hoặc trạng thái
chưa có dữ liệu. Dữ liệu benchmark không được tự động trộn vào dashboard chính.
Nếu đã có dữ liệu cũ, mở rộng khoảng thời gian ở góc trên bên phải.

## Chỉnh sửa và kiểm tra

Dashboard chính: `infra/grafana/dashboards/sentiment.json`.
Dashboard benchmark: `infra/grafana/dashboards/benchmark.json`.
Datasource và cấu hình nạp dashboard nằm trong `infra/grafana/provisioning/`.
Chỉnh JSON để lưu thay đổi vào dự án; thay đổi tạm trong giao diện không được
lưu đè lên dashboard được provision. Grafana kiểm tra file mỗi 10 giây.
Thay đổi cấu hình provisioning cần khởi động lại Grafana.

```powershell
docker compose restart grafana
Invoke-RestMethod http://localhost:3000/api/health
Invoke-RestMethod http://localhost:3000/api/datasources/uid/pg/health
```

Cấu hình dựa trên [dashboard provisioning](https://grafana.com/docs/grafana/latest/administration/provisioning/)
và [PostgreSQL query editor](https://grafana.com/docs/grafana/latest/datasources/postgres/query-editor/)
của Grafana.

Kiểm tra ngày 27/12/2026 trên Grafana 11.3 / Postgres 16:

- Datasource kết nối thành công; cả hai dashboard được provision.
- 17 truy vấn panel × 6 trường hợp lọc và 2 truy vấn biến đều chạy qua API
  Grafana: All, một model, một sản phẩm, tập giao rỗng, nhiều giá trị, tên model
  chứa dấu nháy. Kiểm tra số review/đã chấm và mẫu số rỗng trên 240 review mẫu.
- Kiểm tra bộ lọc bằng trình duyệt, trang chủ mặc định, trạng thái dữ liệu rỗng
  và bố cục màn hình 390 px; không có lỗi JavaScript hoặc truy vấn datasource.
