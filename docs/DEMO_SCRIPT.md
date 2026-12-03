# Kịch bản Demo Vận hành & Bảo vệ Dự án (10–15 phút)

> Tập trung trình diễn **kiến trúc 5 tầng, vận hành đa công cụ trên Docker Compose, xử lý phân tán, điều phối chịu lỗi và giám sát tài nguyên**.

---

## 1. Chuẩn bị trước buổi demo (5 phút)

1. Mở Docker Desktop (cấp ≥ 10–12 GB RAM cho WSL2) và chạy kiểm tra nhanh:
   ```powershell
   .\scripts\dev.ps1 health
   .\scripts\dev.ps1 urls
   ```
2. Mở sẵn **5 tab trình duyệt** tương ứng 5 Web UI:
   - **Tab 1 — HDFS NameNode:** `http://localhost:9870`
   - **Tab 2 — Apache NiFi:** `https://localhost:8443/nifi` (`admin` / `adminpassword123`)
   - **Tab 3 — Spark Master:** `http://localhost:8081`
   - **Tab 4 — HiveServer2 UI:** `http://localhost:10002`
   - **Tab 5 — Apache Airflow:** `http://localhost:8080` (`admin` / `admin`)
3. Mở sẵn 1 cửa sổ PowerShell ở thư mục gốc dự án để chạy lệnh minh họa CLI (`dev.ps1`, `beeline`, `psql`, `stats`).

---

## 2. Phân vai trình bày theo 5 thành viên (12 phút)

### Phần 1 — Hạ tầng Docker Compose & Tự động hóa vận hành (TV1 — 2 phút)
- Trình bày sơ đồ kiến trúc [`docs/architecture.drawio`](architecture.drawio) (5 tầng công cụ, mạng `bigdata-net`, tách storage/compute qua named volumes).
- Chạy `.\scripts\dev.ps1 health` và `.\scripts\dev.ps1 stats` minh họa 10 container khỏe mạnh và kiểm soát RAM qua `.env` / `mem_limit`.
- Giới thiệu cơ chế sao lưu nhanh volume qua `.\scripts\backup_volumes.ps1 -Action backup`.

### Phần 2 — Lưu trữ phân tán HDFS & Thu thập dữ liệu lớn với Apache NiFi (TV2 — 2.5 phút)
- Mở **Tab 2 (NiFi)**: chỉ rõ Process Group `BigLearning Clickstream Ingest` (`ListFile → FetchFile → PutHDFS → LogAttribute`), giải thích Backpressure (`50` object / `512 MB`) và lý do không dùng `SplitText` với file 140 MB.
- Mở **Tab 1 (HDFS NameNode → Utilities → Browse the file system)**: mở `/raw/clickstream` cho thấy đủ 27 file (`3.45 GiB`, `53` blocks).
- Chạy `.\scripts\dev.ps1 verify` trên terminal minh họa đối soát tự động 27 file HDFS + `549,507` dòng `orders_raw` và ghi audit vào PostgreSQL.

### Phần 3 — Xử lý phân tán Spark & Catalog Hive (TV3 — 3 phút)
- Mở **Tab 3 (Spark Master UI)**: chỉ rõ Worker đang đăng ký và danh sách Completed Applications (`biglearning-ingest-to-parquet`, `biglearning-sync-postgres-to-hive`, `biglearning-distributed-summary`).
- Quay lại **Tab 1 (HDFS)** duyệt `/warehouse/clickstream_parquet` cho thấy phân vùng 31 ngày (`event_date=2019-10-01` … `31`) và tỷ lệ nén **3.45 GiB → 796.1 MiB (~4.4x)**.
- Mở **Tab 4 (HiveServer2)** và chạy lệnh kiểm chứng trên terminal:
  ```powershell
  docker compose exec -T hive-server beeline -u jdbc:hive2://localhost:10000 --silent=true -e "SHOW TABLES IN bigdata; SELECT count(*) FROM bigdata.orders; SELECT * FROM bigdata.daily_summary LIMIT 5;"
  ```

### Phần 4 — Điều phối tự động & Chịu lỗi với Apache Airflow (TV4 — 2.5 phút)
- Mở **Tab 5 (Airflow UI → DAG `bigdata_ops_pipeline`)**:
  - Chuyển sang **Graph View** để trình bày luồng 6 task và 2 nhánh Spark chạy song song dưới `LocalExecutor`.
  - Chuyển sang **Grid View** chỉ 2 lần chạy đã kiểm chứng: lần chạy E2E xanh `6/6` task trong **5m 10s**, và lần test `simulate_failure=True` thể hiện retry 2 lần (`try_number=3`) + tự động ghi `FAILED` vào `pipeline_audit`.
- Truy vấn `public.pipeline_audit` trên PostgreSQL minh họa khả năng quan sát toàn bộ lịch sử vận hành:
  ```powershell
  docker compose exec -T postgres-db psql -U admin -d ecommerce -c "SELECT id, stage, rows_out, round(duration_sec::numeric,2) AS sec, status FROM public.pipeline_audit ORDER BY id DESC LIMIT 10;"
  ```

### Phần 5 — Kiểm thử vận hành, Benchmark & Scale ngang (TV5 — 2 phút)
- Trình bày số liệu trong [`docs/benchmark.md`](benchmark.md): hiệu quả nén Parquet Snappy (~4.4x), tính idempotent khi chạy lại nhiều lần và kết quả benchmark 1 vs 2 Spark workers (`--scale spark-worker=2`).
- Minh họa lệnh scale động trên terminal (nếu đủ RAM):
  ```powershell
  docker compose up -d --scale spark-worker=2
  docker compose ps spark-worker
  ```
- Kết luận về khả năng dựng lại sạch từ `docker compose down -v` và quy trình xử lý sự cố chuẩn hóa trong [`docs/runbook.md`](runbook.md).

---

## 3. Câu hỏi phản biện thường gặp & Trả lời nhanh

1. **Tại sao không dùng MapReduce mà dùng Spark trên HDFS?**
   Spark xử lý in-memory và tối ưu DAG execution; cụm chỉ cần NameNode/DataNode cho HDFS và Spark Standalone (`--scale spark-worker=N`) mà không cần thêm YARN nặng RAM trên môi trường Docker cá nhân.
2. **Tại sao cần Hive Metastore khi đã có HDFS?**
   HDFS chỉ lưu file nhị phân; Hive Metastore giữ schema/partition tập trung để cả Spark và công cụ SQL (`beeline` qua HiveServer2) truy vấn cùng một metadata.
3. **Làm sao đảm bảo chạy lại pipeline nhiều lần không bị nhân đôi dữ liệu?**
   Bật `spark.sql.sources.partitionOverwriteMode=dynamic` cho bảng partitioned (`clickstream_events`), `truncate=true` khi ghi đè JDBC (`pipeline_summary`), và kiểm tra tồn tại trước khi `COPY` (`orders_raw`).
4. **Gặp lỗi gì khi tích hợp Spark 3.5.3 với Hive 2.3.2?**
   Hai điểm quan trọng đã xử lý thực tế: (1) image `bde2020/hive` chỉ đọc biến `HIVE_SITE_CONF_*` (không đọc `HIVE_CORE_CONF_*`), và (2) cần bật cả `INT96` timestamp và `spark.sql.parquet.writeLegacyFormat=true` để Hive 2.3.2 đọc đúng cột `DECIMAL`.
