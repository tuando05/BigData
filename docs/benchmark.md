# Báo cáo Benchmark & Kiểm chứng Vận hành (Phase 4)

> Tài liệu tổng hợp **100% số liệu đo thực tế** trong quá trình kiểm chứng Phase 1–4 ngày **02–03/12/2026** trên cụm Docker Desktop (WSL2, `12` CPUs, `7.612 GiB` RAM, Docker Engine `29.9.3`).

---

## 1. Môi trường kiểm thử

- **Hạ tầng:** Docker Engine `29.9.3` (Docker Desktop WSL2, `12` CPUs, `7.612 GiB` RAM cấp cho WSL2)
- **Workload kiểm tải:**
  - `data/logs/clickstream_*.log`: `27` file, `26,011,113` dòng, `3,700,079,160` bytes (`3.45 GiB`), CSV không header
  - `data/orders.csv`: `549,507` dòng (`~80 MiB`), CSV có header
- **Cấu hình Spark:** `spark.driver.memory=512m`, `spark.executor.memory=1536m`, `spark.executor.cores=2`, `spark.sql.shuffle.partitions=32`

---

## 2. Hiệu quả tối ưu lưu trữ trên HDFS (Raw CSV vs Parquet Snappy)

Đo trực tiếp ngày **03/12/2026** qua `hdfs dfs -du -h /raw /warehouse` và `hdfs fsck`:

| Đường dẫn HDFS | Định dạng & Nén | Số dòng | Dung lượng HDFS | Số file / block | Ghi chú |
|---|---|---|---|---|---|
| `/raw/clickstream/` | Raw CSV (không nén) | `26,011,113` | `3.4 G` (`3,700,079,160` bytes) | `27` files / `53` blocks | `hdfs fsck`: `HEALTHY` |
| `/warehouse/clickstream_parquet/` | Parquet (Snappy), partition `event_date` (31 ngày) | `26,011,113` | `797.1 M` | `31` files / `31` blocks | **Giảm ~77% dung lượng (~4.4x)** và giảm `53 → 31` block, `HEALTHY` |
| `/warehouse/orders_parquet/` | Parquet (Snappy) | `549,507` | `26.2 M` | — | Đồng bộ JDBC từ PostgreSQL `orders_raw` |
| `/warehouse/daily_summary/` | Parquet (Snappy) | `93` | `2.9 K` | — | Tổng hợp theo `(event_date, event_type)` |

---

## 3. Thời gian thực thi từng công đoạn (1 Spark Worker)

Số liệu ghi nhận từ `public.pipeline_audit` và Airflow `task_instance` ngày **02/12/2026** (warm cluster) và **03/12/2026** (cold clean rebuild):

| Giai đoạn / Tác vụ | Công cụ | Chạy độc lập (Standalone) | Chạy qua Airflow DAG (`LocalExecutor`) | Kết quả / Sản lượng |
|---|---|---|---|---|
| Khởi tạo & đối soát `orders_raw` | PostgreSQL 15 (`COPY`) | `1.36s` (verify) | `1.73s` – `3.13s` (`verify_hdfs_raw`) | `549,507` dòng |
| Thu thập 27 file log lên HDFS | Apache NiFi 1.25.0 | ~`3m 10s` – `3m 20s` | — | `27/27` file (`3.45 GiB`) |
| Đối soát HDFS (`verify_storage.py`) | HDFS CLI + `fsck` | `5.83s` – `8.38s` | — | `53` blocks, `HEALTHY` |
| `ingest_to_parquet.py` | Spark 3.5.3 + Hive 2.3.2 | `144.31s` – `181.27s` | `206.04s` (warm) / `366.73s` (cold) | `26,011,113` dòng |
| `sync_postgres_to_hive.py` | Spark + JDBC | `21.17s` – `25.34s` | `229.87s` – `395.32s` (chờ executor khi chạy song song trên 1 worker) | `549,507` dòng |
| `distributed_summary.py` | Spark + Hive + JDBC | `25.83s` – `27.38s` | `22.46s` – `36.70s` | `93` dòng (`26,560,620` events) |
| Kiểm tra & ghi audit cuối DAG | HiveServer2 `beeline` + Postgres | — | `9.64s` – `11.82s` | Khớp `100%` Hive ↔ Postgres |
| **Tổng thời gian DAG End-to-End** | Airflow `bigdata_ops_pipeline` | — | **`5m 10s`** (warm) / **`7m 40s`** (cold) | **6/6 task `success`** (`< 30 phút`) |

---

## 4. So sánh mở rộng ngang (`1 Spark Worker` vs `2 Spark Workers`)

Chạy trực tiếp qua `.\scripts\dev.ps1 benchmark` (`python scripts/run_benchmark.py`) ngày **03/12/2026**:

| Spark Job | 1 Worker (giây) | 2 Workers (giây) | Chênh lệch (%) | Phân tích kỹ thuật |
|---|---|---|---|---|
| `ingest_to_parquet.py` (`3.45 GiB`) | `144.31s` | `117.92s` | **`+18.3%` (nhanh hơn 26.4s)** | Tác vụ nặng về đọc CSV + parse + nén Parquet hưởng lợi rõ từ việc chia song song 2 executor (`4` cores tổng) |
| `sync_postgres_to_hive.py` (`549.5k` dòng) | `25.34s` | `34.02s` | `-34.2%` | Đọc JDBC mặc định không chia `partitionColumn` nên chỉ chạy trên 1 task, cộng thêm chi phí khởi động 2 executor trên cùng 1 máy host |
| `distributed_summary.py` (`93` dòng đích) | `25.83s` | `43.20s` | `-67.3%` | Dữ liệu đầu vào đã nén Parquet (`797.1 M`) đọc rất nhanh trên 1 worker; thêm worker thứ 2 trên cùng 1 host làm tăng chi phí shuffle liên container và khởi tạo JVM |

---

## 5. Tài nguyên sử dụng (`docker stats --no-stream`)

Đo thực tế ngày **03/12/2026** trước khi chạy benchmark:

| Container | CPU % | Mem Usage / Limit | Mem % |
|---|---|---|---|
| `airflow` | `2.15%` | `1.082 GiB / 2 GiB` | `54.08%` |
| `nifi` | `1.42%` | `858.2 MiB / 2 GiB` | `41.90%` |
| `hive-server` | `4.84%` | `590.7 MiB / 1 GiB` | `57.69%` |
| `datanode` | `0.29%` | `402.1 MiB / 1.465 GiB` | `26.81%` |
| `hive-metastore` | `0.64%` | `337.8 MiB / 1 GiB` | `32.99%` |
| `namenode` | `0.19%` | `334.1 MiB / 1.465 GiB` | `22.27%` |
| `spark-master` | `0.12%` | `185.9 MiB / 1 GiB` | `18.15%` |
| `biglearning-spark-worker-1` | `0.12%` | `111.5 MiB / 3 GiB` | `3.63%` |
| `postgres-db` | `0.92%` | `59.75 MiB / 768 MiB` | `7.78%` |
| `hive-metastore-postgresql` | `0.01%` | `51.02 MiB / 512 MiB` | `9.96%` |

---

## 6. Kiểm thử chịu lỗi, Sao lưu Volume & Clean Rebuild

| Bài test | Cách thực hiện | Kết quả đo thực tế |
|---|---|---|
| **Idempotency PostgreSQL** | Chạy `.\scripts\dev.ps1 init-pg` 2 lần liên tiếp (02/12/2026) | Lần 1 nạp `549,507` dòng; lần 2 tự bỏ qua `COPY` |
| **Idempotency Spark & Hive** | Chạy `sync_postgres_to_hive` & `distributed_summary` 2 lần liên tiếp (02/12/2026) | Số dòng giữ nguyên (`549,507` và `93` dòng / `26,560,620` events) |
| **Độ bền flow NiFi** | `docker compose rm -sf nifi; docker compose up -d nifi` (02/12/2026) | Process Group (`Stopped=5, Invalid=0`) còn nguyên + đã export `nifi/templates/ecommerce_ingest.xml` |
| **Fault-tolerance & Retry Airflow** | Trigger với `{"simulate_failure": true}` (02/12/2026) | `check_cluster_health` retry đủ 2 lần (`try_number=3`, `state=failed`), các task sau `upstream_failed`, ghi `FAILED` (`id=16`) vào `pipeline_audit` |
| **Backup Named Volumes** | `.\scripts\dev.ps1 backup` (03/12/2026) | Tạo đủ 3 archive trong `backups/20261203_094402/`: `postgres_data` (`105.7 MB`), `hive_metastore_data` (`5.8 MB`), `nifi_conf` (`81.5 KB`) |
| **Clean Rebuild (`down -v`)** | `docker compose down -v` → `up -d` → `init-hdfs` → `init-hive` → `setup-nifi` → `verify` → `trigger-dag` (03/12/2026) | **`09:51:44` → `10:06:26+07:00` (tổng `14 phút 42 giây`, mục tiêu `< 45 phút`)**; 10/10 container Up (`9/9 healthy`), Postgres auto-init `549,507` dòng + DB `airflow`, `27/27` HDFS files, `pipeline_summary` khớp `93` dòng / `26,560,620` events / `9,372,123,469.40` |
