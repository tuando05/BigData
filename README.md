# BigLearning — Nền tảng Lưu trữ, Xử lý Phân tán & Vận hành Big Data

Dự án triển khai hệ thống Big Data end-to-end trên Docker Compose, tập trung vào **kiến trúc tích hợp công cụ, lưu trữ phân tán, xử lý song song và vận hành tự động** với bộ công cụ: **HDFS, Apache NiFi, PostgreSQL, Apache Spark, Apache Hive và Apache Airflow**.

> Dữ liệu thương mại điện tử (`2019-Oct.csv` ~3.45 GB clickstream + `orders.csv` ~80 MB) được sử dụng làm **workload kiểm tải thực tế** để kiểm chứng lưu trữ, nén Parquet, đồng bộ JDBC, điều phối và benchmark hệ thống.
>
> **Mới bắt đầu?** Đọc [`docs/HUONG_DAN_CHAY.md`](docs/HUONG_DAN_CHAY.md) — hướng dẫn chạy từng bước.
> Kế hoạch triển khai: [`docs/KE_HOACH_XAY_DUNG.md`](docs/KE_HOACH_XAY_DUNG.md) · Phân công nhóm: [`docs/PHAN_CHIA_CONG_VIEC.md`](docs/PHAN_CHIA_CONG_VIEC.md)
> Kiến trúc: [`docs/architecture.md`](docs/architecture.md) · Vận hành: [`docs/runbook.md`](docs/runbook.md) · Đặc tả lưu trữ: [`docs/data_dictionary.md`](docs/data_dictionary.md)

---

## 1. Trạng thái hiện tại

| Phase | Nội dung | Trạng thái |
|---|---|---|
| 0 | Nền tảng Docker Compose, healthcheck, volume, git, tài liệu khung | ✅ Hoàn thành & đã verify 23/11/2026 |
| 1 | Lưu trữ phân tán HDFS + schema Postgres + flow NiFi + đối soát (`verify_storage.py`) | ✅ Hoàn thành & đã verify 02/12/2026 |
| 2 | Xử lý phân tán Spark (Parquet Snappy + JDBC Postgres) + Catalog Hive (`bigdata.*`) | ✅ Hoàn thành & đã verify 02/12/2026 |
| 3 | Điều phối vận hành Airflow (`LocalExecutor`, DAG `bigdata_ops_pipeline`, retry, audit) | ✅ Hoàn thành & đã verify 02/12/2026 |
| 4 | Kiểm thử vận hành (`down -v`, fault-tolerance), benchmark (CSV vs Parquet, scale worker) & hồ sơ kiến trúc | ✅ Hoàn thành & đã verify 03/12/2026 |

---

## 2. Kiến trúc tóm tắt (5 tầng công cụ & vận hành)

![Kiến trúc hệ thống BigLearning](docs/architecture.png)

Chi tiết kiến trúc & nguyên tắc vận hành: [`docs/architecture.md`](docs/architecture.md) · Sơ đồ nguồn: [`docs/architecture.drawio`](docs/architecture.drawio).

---

## 3. Yêu cầu môi trường

- Docker Desktop (WSL2 backend) đang chạy, cấp **≥ 10 GB RAM** cho WSL2 (khuyến nghị 10–12 GB).
- Docker Compose v2 (`docker compose version`).
- Git (khuyến nghị).
- Dữ liệu workload (không commit):
  - `data/2019-Oct.csv` — file gốc (tải bằng `python scripts/download_data.py`)
  - `data/orders.csv` — sinh bởi `python scripts/prepare.py`
  - `data/logs/clickstream_*.log` — sinh bởi `python scripts/prepare.py`
- JDBC driver cho Spark: đặt `postgresql-42.7.14.jar` trong `spark/jars/` (hoặc chạy `python scripts/download_data.py --only-jar` để tự tải từ Maven Central).

> Nếu mới clone repo, chạy `python scripts/download_data.py --prepare` để tự động tải JDBC driver + `2019-Oct.csv` và tách dữ liệu đầu vào.

---

## 4. Chạy nhanh

```powershell
# 1) Tạo file cấu hình
Copy-Item .env.example .env

# 2) Bật toàn bộ hệ thống
docker compose up -d

# 3) Theo dõi trạng thái (chờ tất cả "healthy")
docker compose ps

# 4) Xem log khi có service lỗi
docker compose logs -f namenode
```

Hoặc chạy trọn gói bằng `.\scripts\dev.ps1` (Windows PowerShell):

```powershell
.\scripts\dev.ps1 up           # 1. Bật 10 container & chờ healthy
.\scripts\dev.ps1 init-hdfs    # 2. Tạo cấu trúc thư mục HDFS (/raw, /warehouse)
.\scripts\dev.ps1 init-pg      # 3. Tạo schema Postgres & nạp 549,507 dòng orders_raw
.\scripts\dev.ps1 setup-nifi   # 4. Dựng & chạy flow NiFi đẩy 27 file log lên HDFS
.\scripts\dev.ps1 verify       # 5. Đối soát HDFS + Postgres & ghi pipeline_audit
.\scripts\dev.ps1 init-hive    # 6. Khởi tạo database bigdata trên Hive
.\scripts\dev.ps1 trigger-dag  # 7. Kích hoạt Airflow DAG bigdata_ops_pipeline (E2E)

# Tiện ích Phase 4 (khi cần đo hiệu năng & sao lưu):
.\scripts\dev.ps1 benchmark    # Đo dung lượng HDFS, docker stats & Spark 1 vs 2 workers
.\scripts\dev.ps1 backup       # Sao lưu named volumes vào ./backups/
```

---

## 5. Địa chỉ truy cập

| Thành phần | URL | Tài khoản |
|---|---|---|
| HDFS NameNode UI | http://localhost:9870 | — |
| HDFS DataNode UI | http://localhost:9864 | — |
| Apache NiFi | https://localhost:8443/nifi | `admin` / `adminpassword123` |
| Spark Master UI | http://localhost:8081 | — |
| HiveServer2 | `jdbc:hive2://localhost:10000` | — |
| HiveServer2 UI | http://localhost:10002 | — |
| Airflow | http://localhost:8080 | `admin` / `admin` |
| PostgreSQL | `localhost:5432` / db `ecommerce` | `admin` / `adminpassword` |

Tất cả tài khoản/cổng đổi được trong `.env`.

---

## 6. Cấu trúc thư mục

```
BigLearning/
├── docker-compose.yml
├── .env.example
├── .gitignore
├── .gitattributes
├── Makefile
├── hadoop.env
├── hadoop_conf/            # core-site.xml, hdfs-site.xml dùng chung
├── nifi/
│   └── templates/          # Template flow NiFi (ecommerce_ingest.xml)
├── postgres/init/          # DDL khởi tạo orders_raw, pipeline_audit, pipeline_summary & airflow DB
├── hive/init/              # DDL database bigdata trên Hive
├── spark/
│   ├── conf/               # spark-defaults.conf
│   ├── jars/               # postgresql-42.7.14.jar (không commit)
│   └── jobs/               # smoke_test.py, common.py & 3 Spark job chính
├── airflow/                # Dockerfile, requirements.txt cho LocalExecutor
├── dags/                   # Airflow DAG bigdata_ops_pipeline.py
├── scripts/
│   ├── download_data.py    # tải 2019-Oct.csv & JDBC driver
│   ├── prepare.py          # lọc & tách dữ liệu workload
│   ├── dev.ps1             # lệnh tắt vận hành trên Windows
│   ├── init_hdfs.sh        # khởi tạo thư mục HDFS
│   ├── setup_nifi_flow.py  # tự động dựng, export & chạy flow NiFi
│   ├── verify_storage.py   # đối soát HDFS & PostgreSQL
│   ├── backup_volumes.ps1  # sao lưu & khôi phục named volumes
│   └── run_benchmark.py    # benchmark HDFS, docker stats & Spark 1 vs 2 workers
├── docs/
│   ├── HUONG_DAN_CHAY.md   # hướng dẫn chạy từng bước
│   ├── KE_HOACH_XAY_DUNG.md
│   ├── PHAN_CHIA_CONG_VIEC.md
│   ├── architecture.md
│   ├── architecture.drawio # sơ đồ kiến trúc 5 tầng (nguồn draw.io)
│   ├── architecture.png    # ảnh sơ đồ kiến trúc 5 tầng
│   ├── benchmark.md        # số liệu đo hiệu năng & kiểm thử
│   ├── DEMO_SCRIPT.md      # kịch bản demo 5 Web UI
│   ├── runbook.md
│   └── data_dictionary.md
└── data/                   # KHÔNG commit dữ liệu lớn
```

---

## 7. Lệnh thường dùng

```powershell
docker compose ps                          # trạng thái + health
docker compose logs -f spark-master        # log 1 service
docker compose exec namenode hdfs dfs -ls / # duyệt HDFS
docker compose exec postgres-db psql -U admin -d ecommerce
docker compose exec spark-master /opt/spark/bin/spark-submit --version
docker compose up -d --scale spark-worker=2 # mở rộng thêm worker Spark
docker compose down                        # dừng, giữ dữ liệu
docker compose down -v                     # XÓA toàn bộ volume (reset sạch)
```

---

## 8. Lưu ý

- Dữ liệu workload ~3.45 GB đặt trong `./data` (bind mount). Trên Windows, I/O qua bind mount chậm; nếu ingest quá lâu, có thể copy log vào volume nội bộ trước hoặc dùng `max_valid_rows` trong `scripts/prepare.py` khi test luồng.
- `Hive 2.3.2 ↔ Spark 3.5.3`: **đã kiểm chứng tương thích** ngày 23/11/2026 (xem mục 9).
- Không commit `.env`, `data/*.csv`, `data/logs`, file `*.jar`.

## 9. Kết quả kiểm chứng toàn dự án (Phase 0 → Phase 4)

| Phase | Hạng mục kiểm chứng | Kết quả thực tế |
|---|---|---|
| **Phase 0** (23/11/2026) | Hạ tầng Docker Compose & Smoke test | ✅ `10/10` container Up, `9/9` healthy; sửa `HIVE_SITE_CONF_*`, NiFi `$(hostname)`, `hive_metastore_data`; `Spark → HDFS → HiveServer2` pass |
| **Phase 1** (02/12/2026) | Lưu trữ HDFS + NiFi + PostgreSQL | ✅ `27/27` file (`3.45 GiB`, `53` blocks, `HEALTHY`) lên `/raw/clickstream`; `549,507` dòng `orders_raw` (idempotent); recreate NiFi không mất flow |
| **Phase 2** (02/12/2026) | Spark Parquet + Hive + JDBC | ✅ `26,011,113` dòng nén Snappy (`3.4 G` → `797.1 M`, ~`4.4x`), Hive `beeline` (`INT96` + `writeLegacyFormat=true`) & `pipeline_summary` khớp `93` dòng / `26,560,620` events |
| **Phase 3** (02/12/2026) | Airflow `LocalExecutor` + Fault test | ✅ DAG `bigdata_ops_pipeline` chạy xanh `6/6` task (`5m 10s`); test `simulate_failure` retry `try_number=3` + ghi `FAILED` vào `pipeline_audit` |
| **Phase 4** (03/12/2026) | Benchmark, Backup & Clean Rebuild | ✅ Scale 2 Spark workers nhanh hơn `+18.3%` với job `3.45 GiB` (`144.31s` → `117.92s`); backup 3 volume; Clean Rebuild từ `down -v` hoàn tất trong **`14 phút 42 giây`** (`< 45 phút`) |

Chi tiết số liệu đo đạc xem tại [`docs/benchmark.md`](docs/benchmark.md) và kịch bản trình diễn tại [`docs/DEMO_SCRIPT.md`](docs/DEMO_SCRIPT.md).
