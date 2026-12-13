# Big Data — Nền tảng Lưu trữ, Xử lý Phân tán & Vận hành

Hệ thống Big Data end-to-end triển khai trên Docker Compose, tích hợp **HDFS, Apache NiFi, PostgreSQL, Apache Spark 3.5.3, Apache Hive 2.3.2 và Apache Airflow 2.9.3** (dùng bộ dữ liệu `2019-Oct.csv` ~`3.45 GiB` làm workload kiểm tải thực tế).

![Kiến trúc hệ thống Big Data](docs/architecture.png)

---

## Chạy nhanh

```powershell
# 1) Chuẩn bị cấu hình, JDBC driver & dữ liệu nguồn
Copy-Item .env.example .env
python scripts/download_data.py --prepare

# 2) Bật cụm & triển khai toàn bộ pipeline
.\scripts\dev.ps1 up           # bật 10 container & chờ healthy
.\scripts\dev.ps1 init-hdfs    # tạo /raw, /warehouse trên HDFS
.\scripts\dev.ps1 init-pg      # tạo schema & nạp 549,507 dòng orders_raw
.\scripts\dev.ps1 setup-nifi   # dựng flow NiFi & đẩy 27 file lên HDFS
.\scripts\dev.ps1 verify       # đối soát HDFS + PostgreSQL
.\scripts\dev.ps1 init-hive    # tạo database bigdata trên Hive
.\scripts\dev.ps1 trigger-dag  # chạy Airflow DAG bigdata_ops_pipeline (E2E)
```

> Xem chi tiết từng bước, yêu cầu RAM/WSL2 và cấu trúc thư mục tại [`docs/HUONG_DAN_CHAY.md`](docs/HUONG_DAN_CHAY.md) và [`docs/TONG_QUAN.md`](docs/TONG_QUAN.md).

---

## Địa chỉ truy cập Web UI

| Thành phần | URL | Tài khoản mặc định |
|---|---|---|
| HDFS NameNode / DataNode | http://localhost:9870 · http://localhost:9864 | — |
| Apache NiFi | https://localhost:8443/nifi | `admin` / `adminpassword123` |
| Spark Master | http://localhost:8081 | — |
| HiveServer2 (JDBC / UI) | `jdbc:hive2://localhost:10000` · http://localhost:10002 | — |
| Apache Airflow | http://localhost:8080 | `admin` / `admin` |
| PostgreSQL (`ecommerce`) | `localhost:5432` | `admin` / `adminpassword` |

---

## Tài liệu dự án (`docs/`)

| Tài liệu | Nội dung chính |
|---|---|
| [`docs/TONG_QUAN.md`](docs/TONG_QUAN.md) | Yêu cầu môi trường, cấu trúc thư mục, tham chiếu lệnh & kết quả kiểm chứng Phase 0–4 |
| [`docs/HUONG_DAN_CHAY.md`](docs/HUONG_DAN_CHAY.md) | Hướng dẫn cài đặt, chuẩn bị dữ liệu và chạy từng bước |
| [`docs/architecture.md`](docs/architecture.md) | Thiết kế kiến trúc 5 tầng, lưu trữ HDFS/Hive & sơ đồ [`architecture.drawio`](docs/architecture.drawio) |
| [`docs/data_dictionary.md`](docs/data_dictionary.md) | Đặc tả workload kiểm tải & schema PostgreSQL / HDFS / Hive |
| [`docs/benchmark.md`](docs/benchmark.md) | Số liệu đo nén Parquet, `docker stats`, scale 1 vs 2 Spark workers & Clean Rebuild |
| [`docs/runbook.md`](docs/runbook.md) | Xử lý sự cố thường gặp và sao lưu/khôi phục volume |
| [`docs/DEMO_SCRIPT.md`](docs/DEMO_SCRIPT.md) | Kịch bản trình diễn 5 Web UI cho buổi bảo vệ |
| [`docs/KE_HOACH_XAY_DUNG.md`](docs/KE_HOACH_XAY_DUNG.md) | Kế hoạch xây dựng & tiêu chí nghiệm thu Phase 0–4 |
| [`docs/PHAN_CHIA_CONG_VIEC.md`](docs/PHAN_CHIA_CONG_VIEC.md) | Phân chia 5 mảng công việc chính cho 5 thành viên |
