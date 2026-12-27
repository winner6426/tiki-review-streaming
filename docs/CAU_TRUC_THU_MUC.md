# Cấu trúc thư mục

Tài liệu này mô tả cấu trúc thư mục của repo: mỗi thư mục chứa gì, vì sao tổ chức như vậy, và dữ liệu nằm ở đâu.

Ký hiệu: ✅ đã có · ⬜ chưa có, sẽ viết.

---

## 1. Toàn cảnh

```
tiki-review-streaming/
├── README.md                          ⬜ giới thiệu, sơ đồ kiến trúc, cách chạy nhanh
├── docker-compose.yml                 ✅ Kafka, Spark, Postgres, Grafana, Kafka UI
├── requirements.txt                   ✅ thư viện Python chạy trên máy
├── .gitignore                         ✅
├── .env.example                       ⬜ mẫu biến môi trường (commit); .env thật thì không commit
│
├── docs/                              TÀI LIỆU
│   ├── PIPELINE.md                    ✅ thiết kế pipeline và các trade-off
│   ├── KIEN_TRUC.md                   ✅ vì sao chọn kiến trúc này, so sánh phương án khác
│   ├── TODO_CODE.md                   ✅ code còn phải viết, theo từng file
│   ├── NOTE.md                        ✅ giới hạn API Tiki, kết quả đo
│   ├── HUONG_DAN_CHAY_CRAWLER.md      ✅ cách chạy crawler từ đầu
│   ├── CAU_TRUC_THU_MUC.md            ✅ tài liệu này
│   └── images/                        ⬜ sơ đồ kiến trúc, ảnh dashboard cho báo cáo
│
├── infra/                             CẤU HÌNH HẠ TẦNG (mỗi service một thư mục)
│   ├── spark/
│   │   ├── Dockerfile                 ✅ Spark 3.5.5 + Kafka connector + Delta 3.3 + driver Postgres + thư viện model
│   │   ├── requirements-ml.txt        ✅ scikit-learn, pandas, pyarrow, psycopg2, torch (cho bench)
│   │   └── spark-defaults.conf        ✅ bật Delta, địa chỉ master, tài nguyên (cần thêm FAIR, UTC)
│   ├── postgres/
│   │   ├── init.sql                   ✅ tiki_reviews, tiki_products (cần thêm live_sentiment, gold_*)
│   │   └── views.sql                  ⬜ các view cho dashboard
│   └── grafana/
│       ├── provisioning/              ✅ datasource Postgres (uid pg) + nơi nạp dashboard
│       └── dashboards/
│           ├── sentiment.json         ✅ dashboard của benchmark
│           └── pipeline.json          ⬜ dashboard của pipeline thật
│
├── src/                               TOÀN BỘ CODE PYTHON
│   ├── __init__.py                    ✅
│   ├── common/                        DÙNG CHUNG
│   │   ├── __init__.py                ✅
│   │   ├── config.py                  ✅ địa chỉ Kafka, topic, đường dẫn, Postgres (cần thêm phần model, cửa sổ)
│   │   ├── schema.py                  ✅ hợp đồng dữ liệu của message trong Kafka
│   │   └── spark.py                   ⬜ tạo SparkSession, đọc Kafka
│   │
│   ├── ingestion/                     NGUỒN → KAFKA (chạy trên máy)
│   │   ├── __init__.py                ✅
│   │   ├── tiki_client.py             ✅ gọi API Tiki: giới hạn tốc độ, nhận diện bị chặn
│   │   ├── backfill.py                ✅ cào categories → products → reviews
│   │   ├── prepare.py                 ✅ raw/ → Parquet sắp theo thời gian (kho replay)
│   │   └── replay_producer.py         ⬜ kho replay → Kafka với tốc độ cố định (đang viết dở)
│   │
│   ├── streaming/                     KAFKA → DELTA → POSTGRES (chạy trên Spark cluster)
│   │   ├── __init__.py                ✅
│   │   ├── smoke_test.py              ✅ kiểm tra hạ tầng
│   │   ├── transforms.py              ⬜ parse + làm sạch (hàm thuần, test được)
│   │   ├── bronze.py                  ⬜ Q1: Kafka → Delta bronze
│   │   ├── silver.py                  ⬜ Q2: làm sạch → MERGE Delta silver, lỗi → quarantine
│   │   ├── sentiment.py               ⬜ Q3: silver → model LR → Delta sentiment + Postgres tiki_reviews
│   │   ├── windows.py                 ⬜ Q4: sentiment → cửa sổ 1 phút → Postgres live_sentiment
│   │   ├── pg.py                      ⬜ upsert Postgres bằng psycopg2
│   │   └── main.py                    ⬜ chạy tất cả query trong 1 ứng dụng Spark
│   │
│   ├── sentiment/                     MODEL SENTIMENT CỦA PIPELINE
│   │   ├── __init__.py                ⬜
│   │   ├── textnorm.py                ⬜ làm sạch + teencode (chép từ src/bench/)
│   │   ├── teencode.csv               ⬜ từ điển teencode 532 cặp (chép từ src/bench/)
│   │   ├── train.py                   ⬜ train TF-IDF + LR → data/models/lr.joblib
│   │   └── model.py                   ⬜ nạp model, chấm điểm (gọi trong pandas_udf)
│   │
│   ├── bench/                         ✅ BENCHMARK MODEL TRONG STREAMING (đã chạy xong, giữ làm bằng chứng)
│   │   ├── build_dataset.py           ✅ tạo train/test/stream từ raw (tách theo sản phẩm)
│   │   ├── models.py                  ✅ 4 model DL + 3 model ML, cùng giao diện predict
│   │   ├── train_ml.py, try_clean.py  ✅ train NB/LR/SVM, thử bước làm sạch teencode
│   │   ├── textnorm.py, teencode.csv  ✅ làm sạch + teencode
│   │   ├── offline_eval.py            ✅ F1 + tốc độ trên 1 core
│   │   ├── stream_job.py, producer.py ✅ job streaming đo latency + producer theo nhiều tốc độ
│   │   ├── run_stream.sh              ✅ chạy 1 lượt đo
│   │   └── analyze.py, summary.py     ✅ tính p50/p95/p99, gộp bảng RESULTS.md
│   │
│   └── batch/                         JOB CHẠY ĐỊNH KỲ
│       ├── __init__.py                ⬜
│       ├── gold.py                    ⬜ silver + sentiment → bảng tổng hợp (Delta + Postgres)
│       └── maintenance.py             ⬜ OPTIMIZE + VACUUM
│
├── tests/                             KIỂM THỬ (cấu trúc giống src/)
│   └── unit/                          ⬜ test_transforms.py, test_textnorm.py
│
├── notebooks/                         KHÁM PHÁ DỮ LIỆU (không chạy trong pipeline)
│   ├── 01_crawler_explore.ipynb       ⬜ chuyển từ tiki_reviews_crawler.ipynb
│   └── 02_eda_clean.ipynb             ⬜ chuyển từ tiki_clean.ipynb
│
└── data/                              DỮ LIỆU TRÊN MÁY (gitignored, không commit)
    ├── source/                        KHO NGUỒN (nằm trước Kafka)
    │   ├── raw/                       ✅ crawler ghi: categories.json, products/, reviews/, backfill.log
    │   └── replay/                    ✅ prepare.py ghi: Parquet sắp theo created_at
    ├── models/                        ⬜ model của pipeline: lr.joblib + lr.json (mount vào /data/models)
    └── bench/                         ✅ dữ liệu, model và kết quả benchmark (RESULTS.md, CHECKPOINT.md)
```

---

## 2. Vai trò từng thư mục

### `src/`: code, tổ chức theo tầng của pipeline

Đọc tên thư mục là thấy luồng dữ liệu:

```
ingestion/  ──▶  Kafka  ──▶  streaming/  ──▶  Delta lake + Postgres  ──▶  batch/
(nguồn)                     (xử lý liên tục)                              (xử lý định kỳ)
                                    │
                               sentiment/ (model, được Q3 gọi trong pandas_udf)

common/: dùng chung cho tất cả
```

| Thư mục | Chạy ở đâu | Cần thư viện gì |
|---|---|---|
| `common/` | Cả hai nơi | `config.py` và `schema.py` chỉ dùng thư viện chuẩn. `spark.py` cần pyspark |
| `ingestion/` | **Trên máy** (`python -m src.ingestion.<tên>`) | `requests`, `pandas`, `pyarrow`, `kafka-python` |
| `streaming/` | **Trong container Spark** (`spark-submit`) | pyspark, delta (có sẵn trong image) |
| `sentiment/` | Trong container Spark (được `streaming/sentiment.py` gọi) | scikit-learn 1.5.2 (phải đúng phiên bản lúc train) |
| `bench/` | Trong container Spark | torch, transformers, scikit-learn (đã có trong image) |
| `batch/` | Trong container Spark | pyspark, delta |

### `infra/`: chỉ cấu hình, không có code xử lý dữ liệu

Mỗi service một thư mục con: Dockerfile, file `.conf`, file `.sql`. Đổi cấu hình hạ tầng thì không phải đụng vào `src/`, và ngược lại.

### `docs/`, `notebooks/`, `tests/`, `bench/`

- `docs/`: tài liệu thiết kế và hướng dẫn. Đây là nguồn chính để viết báo cáo.
- `notebooks/`: chỉ để khám phá và vẽ biểu đồ. Logic dùng thật phải nằm trong `src/`. Notebook có thể gọi lại `src/` nhưng không chứa logic riêng.
- `tests/`: cấu trúc giống `src/`. Ví dụ `src/streaming/transforms.py` thì test nằm ở `tests/unit/test_transforms.py`.
- `src/bench/` + `data/bench/`: benchmark model sentiment trong streaming (đã xong). Đo hiệu năng pipeline thật (theo số worker, theo tốc độ replay) xem `TODO_CODE.md` mục 20.

---

## 3. Dữ liệu nằm ở đâu

Dữ liệu của đề tài nằm ở **3 nơi**, không có nơi nào nằm trong git:

| Nơi | Đường dẫn | Ai ghi | Ai đọc | Ghi chú |
|---|---|---|---|---|
| **Kho nguồn** | `data/source/raw/`, `data/source/replay/` (trên máy) | crawler, `prepare.py` | `prepare.py`, `replay_producer.py` | Nằm **trước** Kafka, đóng vai hệ thống nguồn |
| **Delta lake** | Volume Docker `lake`, gắn vào `/data/lake` trong container Spark | Spark | Spark | Nằm **sau** Kafka, là đầu ra của pipeline |
| **Postgres** | Volume Docker `pg-data` | `streaming/sentiment.py`, `windows.py`, `silver.py`, `batch/gold.py` | Grafana | Phục vụ truy vấn nhanh |
| **Model** | `data/models/` (mount vào `/data/models`) | `sentiment/train.py` | `sentiment/model.py` trên executor | File `lr.joblib` khoảng 6 MB |

Bên trong Delta lake (`/data/lake/`):

```
/data/lake/
├── bronze/reviews/        ingest_date=YYYY-MM-DD/    message gốc từ Kafka
├── bronze/products/
├── silver/reviews/        review_month=YYYY-MM/      đã làm sạch, không trùng (MERGE chỉ insert)
├── silver/products/                                  lịch sử giá
├── quarantine/reviews/                               message lỗi
├── sentiment/reviews/                                kết quả model: nhãn, score, model_name
├── gold/product_daily/, gold/brand_monthly/          bảng tổng hợp
└── _checkpoints/<tên query>/                         Spark tự quản lý, mỗi query một thư mục
```

**Không nhầm kho nguồn với bronze:** `data/source/` là dữ liệu **đầu vào** (replay từ đây vào Kafka). Bronze là dữ liệu **sau khi đi qua Kafka**. Replay từ bronze thì luồng dữ liệu sẽ chạy vòng tròn.

---

## 4. Nguyên tắc tổ chức

| Nguyên tắc | Áp dụng |
|---|---|
| **Tách hạ tầng khỏi code** | `infra/` chỉ có cấu hình. `src/` chỉ có Python |
| **Tổ chức code theo tầng pipeline** | `ingestion` → `streaming` → `batch` |
| **Mọi giá trị cấu hình ở một chỗ** | `src/common/config.py`, đọc từ biến môi trường. Không viết cứng địa chỉ hay đường dẫn trong các file khác |
| **Hợp đồng dữ liệu ở một chỗ** | `src/common/schema.py` dùng chung cho producer và Spark |
| **Tách hàm thuần khỏi đọc/ghi** | `transforms.py` không đụng Kafka hay Delta, nên viết unit test được |
| **Notebook chỉ để khám phá** | Code dùng thật nằm trong `src/` |
| **Không commit dữ liệu và secret** | `data/`, `.env` trong `.gitignore`. Chỉ commit `.env.example` |
| **Chạy module từ thư mục gốc** | `python -m src.ingestion.backfill ...`, không `cd` vào thư mục con |

---

## 5. Quy ước đặt tên

| Thứ | Quy ước | Ví dụ |
|---|---|---|
| File và thư mục Python | `snake_case` | `replay_producer.py` |
| Topic Kafka | `<nguồn>.<thực thể>.<giai đoạn>` | `tiki.reviews.raw` |
| Bảng Delta | `<tầng>/<thực thể>` | `silver/reviews` |
| Bảng Postgres | `<nguồn>_<thực thể>` | `tiki_reviews` |
| Query Spark (và thư mục checkpoint) | `<tầng>_<thực thể>` | `silver_reviews` |
| Partition | `<cột>=<giá trị>` | `review_month=2024-05` |
| Tài liệu | `CHU_HOA.md` | `PIPELINE.md` |

---

## 6. Sắp xếp lại các file hiện có

Một số file đang nằm ở thư mục gốc và cần chuyển vào đúng chỗ:

| File hiện tại | Chuyển tới | Ghi chú |
|---|---|---|
| `tiki_reviews_crawler.ipynb` | `notebooks/01_crawler_explore.ipynb` | Crawler cũ, đã được thay bằng `src/ingestion/backfill.py` |
| `tiki_clean.ipynb` | `notebooks/02_eda_clean.ipynb` | Logic làm sạch sẽ chuyển sang `src/streaming/transforms.py` |
| `tiki_reviews_crawler.py`, `tiki_clean.py` | Xóa, hoặc chuyển vào `notebooks/` | Bản xuất từ 2 notebook trên, trùng nội dung |
| `data/tiki_reviews_dataset.csv`, `data/tiki_reviews_clean.csv` | `data/legacy/` | Vẫn dùng được làm nguồn replay nhỏ trong lúc chờ cào xong |
