# Tổng quan Dự án Big Data

> Tài liệu tổng hợp yêu cầu môi trường, cấu trúc thư mục đầy đủ, danh sách lệnh vận hành và kết quả kiểm chứng toàn dự án (Phase 0 → Phase 4).

---

## 1. Yêu cầu môi trường & Workload

- **Docker Desktop** (WSL2 backend trên Windows) hoặc Docker Engine + Docker Compose v2.
- **RAM cấp cho Docker/WSL2:** tối thiểu `8 GB`, khuyến nghị **`10–12 GB`**.
- **Python 3.9+** (chỉ dùng chạy các script trợ giúp trên máy host).
- **Workload kiểm tải (không commit lên Git):**
  - `data/2019-Oct.csv` (~`5.67 GB`) — tải bằng `python scripts/download_data.py`
  - `data/orders.csv` (`549,507` dòng, ~`80 MB`) & `data/logs/clickstream_*.log` (`27` file, ~`3.45 GiB`) — sinh bằng `python scripts/prepare.py`
- **PostgreSQL JDBC Driver cho Spark:** `spark/jars/postgresql-42.7.14.jar` — tải tự động bằng `python scripts/download_data.py --only-jar`.

---

## 2. Cấu trúc thư mục đầy đủ

```
BigData/
├── docker-compose.yml            # Định nghĩa 10 service (HDFS, NiFi, Postgres, Hive, Spark, Airflow)
├── .env.example                  # Mẫu biến môi trường (port, user/pass, RAM worker/NiFi)
├── .gitignore                    # Loại trừ .env, data/*.csv, data/logs/, *.jar, backups/
├── .gitattributes                # Chuẩn hóa LF/CRLF đa nền tảng
├── Makefile                      # Lệnh tắt cho Linux/macOS/Make
├── hadoop.env                    # Cấu hình HDFS dùng chung
├── hadoop_conf/                  # core-site.xml, hdfs-site.xml
├── nifi/templates/               # ecommerce_ingest.xml (template flow NiFi đã version hóa)
├── postgres/init/                # 01_schema.sql & 02_airflow_db.sh (tự chạy khi init Postgres)
├── hive/init/                    # 01_databases.sql (database bigdata)
├── spark/
│   ├── conf/                     # spark-defaults.conf (Snappy, INT96, writeLegacyFormat)
│   ├── jars/                     # postgresql-42.7.14.jar (không commit)
│   └── jobs/                     # smoke_test.py, common.py, ingest_to_parquet.py,
│                                 # sync_postgres_to_hive.py, distributed_summary.py
├── airflow/                      # Dockerfile & requirements.txt (LocalExecutor + Docker SDK)
├── dags/                         # bigdata_ops_pipeline.py (6 task điều phối E2E)
├── scripts/
│   ├── download_data.py          # Tải 2019-Oct.csv & JDBC driver
│   ├── prepare.py                # Lọc & tách orders.csv + clickstream_*.log
│   ├── dev.ps1                   # Lệnh tắt vận hành trên Windows PowerShell
│   ├── init_hdfs.sh              # Khởi tạo /raw, /warehouse trên HDFS
│   ├── setup_nifi_flow.py        # Dựng, export template & bật flow NiFi qua REST API
│   ├── verify_storage.py         # Đối soát HDFS + Postgres & ghi pipeline_audit
│   ├── backup_volumes.ps1        # Sao lưu & khôi phục named volumes
│   └── run_benchmark.py          # Đo HDFS, docker stats & benchmark Spark 1 vs 2 workers
├── docs/
│   ├── TONG_QUAN.md              # Tài liệu tổng quan chi tiết (file này)
│   ├── HUONG_DAN_CHAY.md         # Hướng dẫn cài đặt & chạy từng bước
│   ├── architecture.md           # Kiến trúc 5 tầng & nguyên tắc thiết kế
│   ├── architecture.drawio/.png  # Sơ đồ kiến trúc nguồn & ảnh PNG
│   ├── data_dictionary.md        # Đặc tả workload & bảng HDFS/Hive/Postgres
│   ├── benchmark.md              # Số liệu đo hiệu năng & kiểm thử chịu lỗi
│   ├── runbook.md                # Xử lý sự cố & sao lưu/khôi phục
│   ├── DEMO_SCRIPT.md            # Kịch bản trình diễn 5 Web UI (10–15 phút)
│   ├── KE_HOACH_XAY_DUNG.md      # Kế hoạch triển khai Phase 0–4
│   └── PHAN_CHIA_CONG_VIEC.md    # Phân công 5 thành viên
└── data/                         # KHÔNG commit dữ liệu lớn
```

---

## 3. Tham khảo lệnh vận hành

### Qua `.\scripts\dev.ps1` (Windows) hoặc `make` (Linux/macOS)

| Lệnh | Mục đích |
|---|---|
| `up` / `down` / `reset` | Bật, dừng (giữ dữ liệu), hoặc xóa toàn bộ volume và dựng lại |
| `ps` / `health` / `logs [service]` / `urls` | Kiểm tra trạng thái container, xem log, in danh sách Web UI |
| `download-data` / `prepare-data` | Tải `2019-Oct.csv` + JDBC driver và tách dữ liệu đầu vào |
| `init-hdfs` / `init-pg` / `setup-nifi` / `verify` | Triển khai & đối soát Phase 1 (HDFS, PostgreSQL, NiFi) |
| `init-hive` / `run-spark` / `beeline` | Khởi tạo catalog Hive `bigdata`, chạy 3 Spark job và mở SQL CLI |
| `trigger-dag` | Unpause & kích hoạt Airflow DAG `bigdata_ops_pipeline` |
| `backup` / `benchmark` / `stats` | Sao lưu volume, đo benchmark 1 vs 2 workers, xem `docker stats` |

### Lệnh Docker Compose trực tiếp hay dùng

```powershell
docker compose ps                              # Trạng thái + health
docker compose logs -f spark-master            # Xem log 1 service
docker compose exec namenode hdfs dfs -ls /    # Duyệt HDFS
docker compose exec postgres-db psql -U admin -d ecommerce
docker compose up -d --scale spark-worker=2    # Mở rộng ngang thêm Spark Worker
docker compose down -v                         # Xóa sạch container + volume
```

---

## 4. Kết quả kiểm chứng toàn dự án (Phase 0 → Phase 4)

| Phase | Hạng mục kiểm chứng | Kết quả thực tế |
|---|---|---|
| **Phase 0** (23/11/2026) | Hạ tầng Docker Compose & Smoke test | ✅ `10/10` container Up, `9/9` healthy; sửa `HIVE_SITE_CONF_*`, NiFi `$(hostname)`, `hive_metastore_data`; `Spark → HDFS → HiveServer2` pass |
| **Phase 1** (02/12/2026) | Lưu trữ HDFS + NiFi + PostgreSQL | ✅ `27/27` file (`3.45 GiB`, `53` blocks, `HEALTHY`) lên `/raw/clickstream`; `549,507` dòng `orders_raw` (idempotent); recreate NiFi không mất flow |
| **Phase 2** (02/12/2026) | Spark Parquet + Hive + JDBC | ✅ `26,011,113` dòng nén Snappy (`3.4 G` → `797.1 M`, ~`4.4x`), Hive `beeline` (`INT96` + `writeLegacyFormat=true`) & `pipeline_summary` khớp `93` dòng / `26,560,620` events |
| **Phase 3** (02/12/2026) | Airflow `LocalExecutor` + Fault test | ✅ DAG `bigdata_ops_pipeline` chạy xanh `6/6` task (`5m 10s`); test `simulate_failure` retry `try_number=3` + ghi `FAILED` vào `pipeline_audit` |
| **Phase 4** (03/12/2026) | Benchmark, Backup & Clean Rebuild | ✅ Scale 2 Spark workers nhanh hơn `+18.3%` với job `3.45 GiB` (`144.31s` → `117.92s`); backup 3 volume; Clean Rebuild từ `down -v` hoàn tất trong **`14 phút 42 giây`** (`< 45 phút`) |

---

## 5. Lưu ý vận hành quan trọng

- **Bind mount Windows:** Đọc `3.45 GiB` log trực tiếp từ `./data` trên Windows có thể chậm hơn Linux native; dùng `python scripts/prepare.py --max-rows 5000000` nếu muốn tạo bộ mẫu nhỏ test nhanh.
- **Tương thích Spark 3.5.3 ↔ Hive 2.3.2:** Đã bật `spark.sql.parquet.outputTimestampType=INT96` và `spark.sql.parquet.writeLegacyFormat=true` để HiveServer2 đọc chuẩn cả `TIMESTAMP` và `DECIMAL`.
- **Tên volume Compose:** Project dùng `name: bigdata` trong `docker-compose.yml`, nên các volume được tạo dưới tiền tố `bigdata_*`.
- **Git hygiene:** Không commit `.env`, `data/*.csv`, `data/logs/`, `*.jar`, `backups/`.
