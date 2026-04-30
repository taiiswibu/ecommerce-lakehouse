# Modern E-Commerce Data Lakehouse 

## Tổng quan Dự án

Dự án này triển khai kiến trúc **Modern Data Stack (MDS) Lakehouse** để trích xuất, lưu trữ, biến đổi và trực quan hóa dữ liệu sản phẩm từ DummyJSON API. Dự án minh họa cách xây dựng một nền tảng dữ liệu có khả năng mở rộng, tách biệt **Tính toán (Compute)** và **Lưu trữ (Storage)** bằng các công cụ Big Data mã nguồn mở như **MinIO, Trino, Apache Iceberg, dbt và Apache Airflow**.

### Những gì đã Học & Triển khai

- **Ingestion Tự động:** Script Python tùy chỉnh để fetch dữ liệu API, chuyển đổi sang định dạng Parquet trực tiếp trong bộ nhớ (in-memory) trước khi tải lên S3.
- **Kiến trúc Lakehouse:** Sử dụng định dạng bảng Apache Iceberg, cho phép thực hiện giao dịch ACID ngay trên Data Lake.
- **Biến đổi Dữ liệu Mở rộng:** dbt kết hợp với DuckDB để thực hiện các phép biến đổi SQL hiệu năng cao, xử lý trực tiếp trên dữ liệu S3 mà không cần di chuyển.
- **Federated Query Engine:** Trino đóng vai trò engine SQL phân tán, truy vấn dữ liệu tại chỗ mà không cần di chuyển.
- **Điều phối Pipeline:** Apache Airflow quản lý toàn bộ pipeline hàng ngày theo luồng `Ingest ➔ Transform ➔ Serve`.
- **Cảnh báo Thời gian thực:** Tích hợp Telegram Bot tự động gửi thông báo khi pipeline hoàn tất hoặc gặp lỗi.
- **BI Tương tác:** Apache Superset phục vụ dashboarding và khai thác insight kinh doanh.

---

##  Sơ đồ Kiến trúc

```
┌──────────────────────────────────────────────────────────────────────┐
│                   🌬️  Apache Airflow  (Điều phối)                    │
│                                                                      │
│  ┌───────────────┐    ┌────────────────┐    ┌──────────────────────┐ │
│  │ DummyJSON API │───▶│  🐍 Python     │───▶│  🪣 MinIO            │ │
│  │   (Nguồn)     │    │  Crawler       │    │  Bronze Layer        │ │
│  └───────────────┘    │  fetch_dummy   │    │  s3://raw-data/      │ │
│                       └────────────────┘    └──────────┬───────────┘ │
│                                                        │             │
│                                                        ▼             │
│  ┌───────────────┐    ┌──────────────────────────────────────────┐   │
│  │  🐘 Postgres  │◀──▶│  🔨 dbt + DuckDB  (Transform)           │   │
│  │   Metastore   │    │  READ_PARQUET → aggregate → write back   │   │
│  └───────────────┘    └──────────────────────┬───────────────────┘   │
│                                              │                       │
│                                              ▼                       │
│                       ┌──────────────────────────────────────────┐   │
│                       │  🪣 MinIO  Gold Layer  s3://gold-data/   │   │
│                       └──────────────────────┬───────────────────┘   │
│                                              │                       │
│                                              ▼                       │
│                       ┌──────────────────────────────────────────┐   │
│                       │  ⚡ Trino  (Serving)   Iceberg Catalog   │   │
│                       └──────────┬───────────────────┬───────────┘   │
│                                  │                   │               │
│                                  ▼                   ▼               │
│                    ┌─────────────────┐   ┌───────────────────┐       │
│                    │  📊 Superset    │   │  📱 Telegram Bot  │       │
│                    │  Dashboard BI   │   │   Alert System    │       │
│                    └─────────────────┘   └───────────────────┘       │
└──────────────────────────────────────────────────────────────────────┘
```

---

## Tech Stack & Kiến trúc

| Tầng | Thành phần | Công nghệ | Mô tả |
| :--- | :--- | :--- | :--- |
| **Ingestion** | Trích xuất Dữ liệu |  `Python` (Requests, Pandas) | Fetch dữ liệu API, xử lý JSON thành DataFrame và upload lên MinIO dưới dạng Parquet. |
| **Storage** | Object Store |  `MinIO` | Lưu trữ tương thích S3, chứa `raw-data` (Bronze) và `gold-data` (Transformed). |
| **Metadata** | Metastore |  `Postgres` | Lưu trữ metadata bảng Iceberg cho Trino, đồng thời là backend DB cho Superset & Airflow. |
| **Compute** | SQL Engine |  `Trino` | Query engine phân tán, truy vấn dữ liệu trên MinIO thông qua Iceberg catalog. |
| **Transform** | Data Modeling |  `dbt` + `DuckDB` | Đọc Parquet thô, biến đổi dữ liệu và ghi file Parquet đã xử lý về MinIO. |
| **Orchestration** | Scheduler |  `Apache Airflow` | Điều phối pipeline với phụ thuộc nghiêm ngặt (`Ingest` >> `Transform`). |
| **Alerting** | Thông báo |  `Telegram Bot` | Gửi thông báo tự động khi pipeline thành công hoặc thất bại. |
| **Visualization** | BI Tool |  `Apache Superset` | Kết nối Trino qua SQLAlchemy để trực quan hóa các chỉ số kinh doanh. |

---

##  Cấu trúc Dự án

```text
ecommerce-lakehouse/
├── dags/                    # Định nghĩa Airflow DAG
│   └── daily_pipeline.py    # Pipeline điều phối chính (có tích hợp Telegram alert)
├── ingestion/               # Script Python trích xuất dữ liệu
│   └── fetch_dummy.py       # Fetch DummyJSON và tải lên MinIO
├── transform/               # dbt project cho các bước biến đổi
│   ├── models/              # Các câu SQL (Staging & Marts)
│   ├── dbt_project.yml
│   └── profiles.yml         # Cấu hình kết nối dbt-DuckDB
├── docker-compose.yml       # Hạ tầng (MinIO, Trino, Postgres, Superset, Airflow)
├── requirements.txt         # Các thư viện Python cần thiết
└── README.md                # Tài liệu dự án
```

---

##  Hướng dẫn Khởi động

### 1. Yêu cầu Hệ thống

- **Docker & Docker Compose** đã được cài đặt trên máy.
- **Python 3.10+** (nếu chạy script thủ công ở local).

### 2. Khởi động Hạ tầng

Khởi chạy toàn bộ các thành phần (MinIO, Postgres, Trino, Superset, Airflow) bằng Docker Compose:

```bash
docker compose up -d
```

### 3. Chạy Pipeline Thủ công (qua Terminal)

Nếu muốn chạy pipeline thủ công thay vì dùng Airflow:

```bash
# Bước 1: Fetch dữ liệu từ API và tải lên MinIO
docker compose exec airflow python /opt/airflow/ingestion/fetch_dummy.py

# Bước 2: Biến đổi dữ liệu bằng dbt
docker compose exec airflow bash -c "cd /opt/airflow/transform && dbt run --target dev"
```

---

##  Giám sát & Truy cập

| Dịch vụ | URL | Thông tin đăng nhập (Mặc định) |
| :--- | :--- | :--- |
| MinIO Console | http://localhost:9001 | `admin` / `password123` |
| Trino UI | http://localhost:8080 | `admin` |
| Apache Airflow | http://localhost:8081 | `admin` / (lấy pass: `docker compose logs airflow \| grep "password"`) |
| Apache Superset | http://localhost:8088 | `admin` / `admin` |

---

##  Luồng Xử lý Dữ liệu (Hoạt động bên dưới)

###  Tầng Bronze (Dữ liệu Thô)

1. `fetch_dummy.py` gọi API sản phẩm của DummyJSON.
2. Thay vì lưu CSV xuống máy, script sử dụng `pandas` và `pyarrow` để chuyển đổi JSON trực tiếp sang định dạng cột `.parquet` trong RAM.
3. File Parquet được upload lên `s3://raw-data/` trong MinIO.

###  Tầng Gold (Data Marts)

1. dbt sử dụng adapter DuckDB để đọc các file `.parquet` thô qua `READ_PARQUET('s3://...')`.
2. Thực hiện các phép tổng hợp (ví dụ: tính giá trung bình, tổng tồn kho theo danh mục).
3. Kết quả được ghi ngược về MinIO dưới dạng Parquet tại `s3://gold-data/`.

###  Tầng Serving

1. Trino kết nối với dữ liệu thông qua định dạng bảng Apache Iceberg.
2. PostgreSQL đóng vai trò catalog, theo dõi vị trí các file dữ liệu. **Trino không lưu trữ dữ liệu — nó chỉ thực hiện tính toán.**

###  Trực quan hóa

Apache Superset xử lý Trino như một cơ sở dữ liệu quan hệ thông thường để vẽ các biểu đồ tương tác.

---

##  Điều phối với Airflow

Quá trình làm mới dữ liệu hàng ngày được **tự động hóa hoàn toàn**.

- **Tên DAG:** `ecommerce_daily_pipeline`
- **Logic:** DAG đảm bảo bước biến đổi (`dbt run`) **chỉ được thực thi khi bước ingestion (`fetch_dummy.py`) thành công**. Nếu API gặp lỗi, pipeline dừng lại ngay, bảo vệ Data Lake khỏi dữ liệu bẩn (dirty data).

---

##  Hệ thống Cảnh báo Telegram

Pipeline được tích hợp **Telegram Bot** (`@taidata_bot`) để gửi thông báo tự động sau mỗi lần chạy, không cần theo dõi Airflow thủ công.

### Cơ chế hoạt động

Mỗi DAG được cấu hình hai callback xử lý hai kịch bản:

```python
def on_success_alert(context):
    """Gửi thông báo Telegram khi pipeline chạy thành công"""
    dag_name = context['dag'].dag_id
    text = (
        f" *Pipeline hoàn tất thành công*\n"
        f"DAG: `{dag_name}`\n"
        f"Dữ liệu Lakehouse đã được cập nhật."
    )
    send_telegram_msg(text)

def on_failure_alert(context):
    """Gửi thông báo Telegram khi pipeline thất bại"""
    dag_name = context['dag'].dag_id
    task_name = context['task_instance'].task_id
    text = (
        f" *Pipeline thất bại*\n"
        f"DAG: `{dag_name}`\n"
        f"Task lỗi: `{task_name}`\n"
        f"Vui lòng kiểm tra Airflow để xử lý."
    )
    send_telegram_msg(text)
```

Ngay sau khi Airflow hoàn tất pipeline, bot tự động gửi thông báo xác nhận về Telegram — phát hiện lỗi nhanh hơn đáng kể so với kiểm tra thủ công.

---

## 🖼️ Screenshots

### 1. MinIO S3 Storage — Bronze & Gold Layer

Bucket `gold-data` chứa các thư mục `fct_products` và `superset_products` sau khi dbt transform thành công. Bucket `raw-data` lưu dữ liệu Parquet thô từ API.

![MinIO Screenshot](./pic/anh1.png)

### 2. Trino Cluster Overview

Trino v480 chạy trên môi trường Docker với 1 Active Worker, sẵn sàng nhận truy vấn từ Superset thông qua Iceberg catalog.

![Trino Screenshot](./pic/anh2.png)

### 3. Airflow DAG — Điều phối Tự động

DAG `ecommerce_daily_pipeline` với 2 task chạy thành công (màu xanh): `run_python_ingestion` → `run_dbt_transformation`. Task dependency đảm bảo dbt chỉ chạy sau khi ingestion hoàn tất.

![Airflow Screenshot](./pic/anh3.png)

### 4. Superset Dashboard — E-Commerce Lakehouse

Dashboard trực quan hóa 3 chỉ số: số lượng sản phẩm theo ngành hàng, tỷ trọng giá trị tồn kho theo danh mục, và tổng giá trị kho **1.57M**.

![Superset Screenshot](./pic/anh4.png)

### 5. Telegram Bot — Real-time Pipeline Alert

Bot `@taidata_bot` tự động gửi thông báo "Pipeline hoàn tất thành công" kèm tên DAG `ecommerce_daily_pipeline` ngay sau khi Airflow hoàn tất, không cần theo dõi thủ công.

![Telegram Alert](./pic/ảnh5.png)

---

##  Ghi chú Thiết kế Kiến trúc

### Tại sao dùng dbt + DuckDB để Transform thay vì Trino?

Đây là câu hỏi cốt lõi của kiến trúc này. Thiết kế tuân theo mô hình **Tách biệt Storage và Compute**:

- **Trino** bản chất là một Query Engine mạnh, được tối ưu để **phục vụ user truy vấn Dashboard (Serving Layer)**. Nếu dùng Trino để xử lý dữ liệu thô (ETL/ELT), hệ thống sẽ bị nghẽn cổ chai (bottleneck) khi nhiều user truy cập đồng thời.
- **DuckDB (In-process DB)** được nhúng thẳng vào bước dbt, cho phép xử lý dữ liệu trực tiếp từ S3. Điều này **chia sẻ gánh nặng tính toán**, giúp toàn bộ kiến trúc Lakehouse tối ưu cả về chi phí lẫn hiệu năng.

### Tại sao cần Telegram Alert thay vì chỉ xem Airflow UI?

Trong môi trường production, Data Engineer không thể ngồi theo dõi màn hình Airflow cả ngày. Telegram Bot giải quyết vấn đề này bằng cách **đẩy thông báo chủ động (push notification)** ngay khi có sự kiện, giúp phát hiện và xử lý lỗi nhanh hơn đáng kể.

---

*Author: **Vỏ Văn Tài** 

