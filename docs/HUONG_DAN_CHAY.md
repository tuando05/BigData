# HƯỚNG DẪN CHẠY DỰ ÁN BIGLEARNING

> Dành cho người clone project về máy và muốn chạy lại từ đầu.
> Trạng thái hiện tại: **Đã hoàn thành & verify toàn bộ Phase 0–4 (03/12/2026)** — hỗ trợ dựng lại sạch từ `docker compose down -v` đến chạy xong toàn trình pipeline trong ~15 phút.

---

## 0. Checklist nhanh (nếu đã quen)

```powershell
# Tại thư mục gốc project
Copy-Item .env.example .env
docker compose up -d
docker compose ps          # chờ tất cả (healthy)
```

Sau đó mở:
- HDFS: http://localhost:9870
- NiFi: https://localhost:8443/nifi
- Spark: http://localhost:8081
- Airflow: http://localhost:8080
- Hive UI: http://localhost:10002

Nếu gặp lỗi, xem mục 8 bên dưới.

---

## 1. Yêu cầu môi trường

| Thành phần | Yêu cầu |
|---|---|
| OS | Windows 10/11 (hướng dẫn này dùng PowerShell); Linux/macOS dùng lệnh tương tự |
| Docker | Docker Desktop đang chạy, dùng WSL2 backend |
| RAM cho Docker/WSL2 | **tối thiểu 8 GB**, khuyến nghị 10–12 GB |
| Ổ đĩa trống | ≥ 15 GB (image + dữ liệu + volume) |
| Python | 3.9+ (chỉ cần cho `scripts/prepare.py`) |
| Git | Khuyến nghị, để quản lý phiên bản |

Kiểm tra nhanh:

```powershell
docker version
docker compose version
python --version
```

Nếu `docker version` báo `failed to connect to the docker API` → **mở Docker Desktop và chờ đến khi icon chuyển xanh**.

### Cấu hình RAM cho WSL2 (nếu máy yếu)

Tạo/chỉnh `%UserProfile%\.wslconfig`:

```ini
[wsl2]
memory=12GB
processors=4
swap=4GB
```

Sau đó:

```powershell
wsl --shutdown
```

rồi mở lại Docker Desktop.

---

## 2. Chuẩn bị dữ liệu nguồn

Project cần 3 thứ trong thư mục `data/`:

```
data/2019-Oct.csv              # file gốc (~5.6 GB)
data/orders.csv                # sinh tự động (~80 MB, ~549.5k dòng)
data/logs/clickstream_*.log    # sinh tự động (27 file, ~3.45 GB)
```

### Trường hợp đã có sẵn `orders.csv` và `data/logs/`

Bỏ qua bước này.

### Trường hợp chưa có `2019-Oct.csv` hoặc thiếu `postgresql-42.7.14.jar`

Chạy từ **thư mục gốc project**:

```powershell
# Tải JDBC driver + 2019-Oct.csv (qua Kaggle CLI) và tự động tách dữ liệu:
python scripts/download_data.py --prepare

# Hoặc tải trực tiếp từ URL (.csv / .zip / .gz):
python scripts/download_data.py --url <LINK_TAI_TRUC_TIEP> --prepare

# Nếu chỉ cần tải JDBC driver cho Spark (đã có sẵn data/):
python scripts/download_data.py --only-jar
```

### Trường hợp đã có sẵn `2019-Oct.csv`, cần tách lại `orders.csv` và `data/logs/`

Chạy từ **thư mục gốc project**:

```powershell
python scripts/prepare.py
```

Script sẽ:
- tự động xóa các file `clickstream_*.log` cũ trong `data/logs/` (tránh lẫn dữ liệu giữa các lần chạy),
- lọc bỏ dòng lỗi/thiếu trường,
- tách các dòng `purchase` → `data/orders.csv`,
- tách các dòng còn lại → `data/logs/clickstream_1.log` … `clickstream_27.log` (mỗi file 1 triệu dòng).

> Lưu ý: chạy full file sẽ mất vài phút và cần thêm ~4 GB dung lượng đĩa.
> Muốn chạy thử nhanh với bộ mẫu nhỏ (~650 MB), truyền cờ dòng lệnh:
> `python scripts/prepare.py --max-rows 5000000`

Kiểm tra kết quả:

```powershell
Get-ChildItem data
(Get-ChildItem data\logs).Count      # kỳ vọng: 27
```

---

## 3. Tạo file cấu hình `.env`

```powershell
Copy-Item .env.example .env
```

Mặc định là đủ để chạy. Chỉ sửa khi:
- cổng bị app khác chiếm (xem mục 8.1),
- muốn đổi mật khẩu,
- muốn tăng RAM cho Spark worker (`SPARK_WORKER_MEMORY`).

> File `.env` đã nằm trong `.gitignore`, không bị commit.

---

## 4. Khởi động hệ thống

Đảm bảo Docker Desktop đang chạy, sau đó tại thư mục gốc:

```powershell
docker compose up -d
```

Lần đầu sẽ mất **3–5 phút** (NiFi mở gói NAR, Hive khởi tạo metastore).
Trong lúc chờ có thể theo dõi:

```powershell
docker compose ps
docker compose logs -f namenode
```

### Trạng thái mong đợi

```
NAME                         STATUS
namenode                     Up ... (healthy)
datanode                     Up ... (healthy)
postgres-db                  Up ... (healthy)
nifi                         Up ... (healthy)
hive-metastore-postgresql    Up ... (healthy)
hive-metastore               Up ... (healthy)
hive-server                  Up ... (healthy)
spark-master                 Up ... (healthy)
biglearning-spark-worker-1   Up ...            <-- không có healthcheck, chỉ cần Up
airflow                      Up ... (healthy)
```

Nếu một service `unhealthy` hoặc restart liên tục, xem mục 8.

---

## 5. Kiểm tra hệ thống sau khi khởi động

### 5.1. Kiểm tra HDFS

```powershell
docker compose exec namenode hdfs dfs -ls /
```

### 5.2. Ghi/đọc thử một file trên HDFS

```powershell
docker compose exec namenode sh -c "echo hello-biglearning > /tmp/probe.txt && hdfs dfs -mkdir -p /tmp && hdfs dfs -put -f /tmp/probe.txt /tmp/probe.txt && hdfs dfs -cat /tmp/probe.txt && hdfs dfs -rm /tmp/probe.txt"
```

Kỳ vọng in ra: `hello-biglearning`.

### 5.3. Kiểm tra Spark cluster

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --version
```

Chạy thử tính Pi trên cluster:

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --class org.apache.spark.examples.SparkPi /opt/spark/examples/jars/spark-examples_2.12-3.5.3.jar 10
```

Kỳ vọng có dòng: `Pi is roughly 3.14...`

### 5.4. Kiểm tra Spark → HDFS → Hive Metastore

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/jobs/smoke_test.py
```

Kỳ vọng:

```
ROW_COUNT=2
TABLES=probe
```

Kiểm tra bằng HiveServer2:

```powershell
docker compose exec hive-server beeline -u jdbc:hive2://localhost:10000 -e "select * from smoke_db.probe;"
```

Dọn dữ liệu test (nên làm để môi trường sạch):

```powershell
docker compose exec hive-server beeline -u jdbc:hive2://localhost:10000 -e "drop table if exists smoke_db.probe; drop database if exists smoke_db;"
```

### 5.5. Kiểm tra Airflow

Mở http://localhost:8080/health — kỳ vọng `{"metadatabase":{"status":"healthy"},...}`.

---

## 6. Truy cập các giao diện

| Thành phần | URL | Tài khoản |
|---|---|---|
| HDFS NameNode | http://localhost:9870 | — |
| HDFS DataNode | http://localhost:9864 | — |
| NiFi | https://localhost:8443/nifi | `admin` / `adminpassword123` |
| Spark Master | http://localhost:8081 | — |
| HiveServer2 UI | http://localhost:10002 | — |
| Airflow | http://localhost:8080 | `admin` / `admin` |
| PostgreSQL | `localhost:5432`, db `ecommerce` | `admin` / `adminpassword` |
| HiveServer2 JDBC | `jdbc:hive2://localhost:10000` | — |

- NiFi dùng HTTPS với chứng chỉ tự ký → trình duyệt sẽ cảnh báo, chọn **Advanced → Proceed**.
- Tài khoản/cổng đổi trong `.env`; sau khi đổi phải chạy lại `docker compose up -d`.
- Xem nhanh danh sách URL: `.\scripts\dev.ps1 urls`

---

## 7. Lệnh thường dùng

### Dùng script tiện ích (Windows)

```powershell
.\scripts\dev.ps1 up                  # bật hệ thống
.\scripts\dev.ps1 health              # xem trạng thái container
.\scripts\dev.ps1 download-data       # tải 2019-Oct.csv & JDBC driver
.\scripts\dev.ps1 prepare-data        # tách 2019-Oct.csv -> orders.csv + logs
.\scripts\dev.ps1 init-hdfs           # tạo thư mục /raw, /warehouse trên HDFS
.\scripts\dev.ps1 init-pg             # tạo schema & nạp orders.csv vào orders_raw
.\scripts\dev.ps1 setup-nifi          # dựng flow NiFi, export template & ingest
.\scripts\dev.ps1 verify              # đối soát 27 file HDFS & orders_raw
.\scripts\dev.ps1 init-hive           # tạo database bigdata trên Hive
.\scripts\dev.ps1 run-spark           # chạy thủ công 3 job Spark Phase 2
.\scripts\dev.ps1 trigger-dag         # unpause & chạy Airflow DAG E2E
.\scripts\dev.ps1 backup              # sao lưu named volumes ra ./backups/
.\scripts\dev.ps1 benchmark           # đo HDFS, docker stats & Spark 1 vs 2 workers
.\scripts\dev.ps1 beeline             # mở HiveServer2 CLI
.\scripts\dev.ps1 stats               # xem RAM/CPU các container
.\scripts\dev.ps1 logs                # log tất cả
.\scripts\dev.ps1 logs nifi           # log 1 service
.\scripts\dev.ps1 hdfs                # liệt kê HDFS root
.\scripts\dev.ps1 psql                # mở psql database ecommerce
.\scripts\dev.ps1 spark               # kiểm tra Spark
.\scripts\dev.ps1 urls                # in danh sách URL
.\scripts\dev.ps1 down                # dừng, giữ dữ liệu
.\scripts\dev.ps1 reset               # XÓA volume rồi dựng lại (có xác nhận)
```

Nếu PowerShell chặn script:

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\dev.ps1 up
```

### Dùng Docker Compose trực tiếp

```powershell
docker compose ps                       # trạng thái
docker compose logs -f --tail=200       # log
docker compose stop                     # dừng, giữ container
docker compose down                     # xóa container, GIỮ volume/dữ liệu
docker compose down -v                  # xóa cả volume (reset sạch)
docker compose restart nifi             # restart 1 service
docker compose up -d --scale spark-worker=2   # thêm worker
```

### Truy vấn Hive / Postgres

```powershell
docker compose exec hive-server beeline -u jdbc:hive2://localhost:10000 -e "show databases;"
docker compose exec postgres-db psql -U admin -d ecommerce -c "\dt"
```

---

## 8. Lỗi thường gặp và cách xử lý

### 8.1. `port is already allocated`

Cổng bị app khác chiếm (hay gặp: 5432, 8080, 8081). Kiểm tra:

```powershell
netstat -ano | findstr :8080
```

Sửa cổng trong `.env`, ví dụ:

```ini
POSTGRES_PORT=55432
AIRFLOW_PORT=8088
SPARK_MASTER_WEB_PORT=8082
```

Rồi chạy lại:

```powershell
docker compose up -d
```

### 8.2. `failed to connect to the docker API`

Docker Desktop chưa chạy. Mở Docker Desktop, chờ icon xanh, rồi thử lại.

### 8.3. Container bị kill / exit code 137 / máy ì

Thiếu RAM. Tăng RAM cho WSL2 (mục 1), hoặc giảm tài nguyên trong `.env`:

```ini
SPARK_WORKER_MEMORY=1G
SPARK_WORKER_MEM_LIMIT=2g
```

### 8.4. `dependency failed to start: container hive-metastore is unhealthy`

```powershell
docker compose logs --tail=100 hive-metastore
```

- Nếu thấy `Version information not found in metastore` hoặc `jdbc:derby`:
  kiểm tra biến môi trường phải là `HIVE_SITE_CONF_javax_jdo_option_ConnectionURL`
  (không phải `HIVE_CORE_CONF_...`).
- Nếu metastore-postgresql chưa sẵn sàng:

```powershell
docker compose restart hive-metastore
```

- Nếu schema hỏng, reset riêng metastore:

```powershell
docker compose rm -sf hive-metastore hive-server hive-metastore-postgresql
docker volume rm biglearning_hive_metastore_data
docker compose up -d
```

### 8.5. NameNode không lên / DataNode không kết nối

```powershell
docker compose logs --tail=100 namenode
docker compose exec namenode hdfs dfsadmin -safemode leave
```

Nếu volume HDFS hỏng (chỉ khi mới chạy thử):

```powershell
docker compose down -v
docker compose up -d
```

### 8.6. NiFi unhealthy nhưng UI vẫn mở được

Đây là lỗi healthcheck cũ (đã sửa). Kiểm tra bên trong container:

```powershell
docker exec nifi sh -c 'curl -fk -s -o /dev/null -w "%{http_code}" https://$(hostname):8443/nifi-api/access/config'
```

Kỳ vọng: `200`. Nếu compose cũ vẫn dùng `localhost` trong healthcheck, cập nhật lại file compose
(NiFi bind vào hostname container, không bind localhost).

### 8.7. Spark job ghi ra `file://` thay vì HDFS

```powershell
docker compose exec spark-master env | findstr HADOOP_CONF_DIR
```

Kỳ vọng: `/opt/spark/hadoop-conf`. Kiểm tra file:

```powershell
docker compose exec spark-master cat /opt/spark/hadoop-conf/core-site.xml
```

Phải có `hdfs://namenode:9000`.

### 8.8. Airflow không thấy DAG hoặc báo lỗi import

DAG chính nằm tại [`dags/bigdata_ops_pipeline.py`](../dags/bigdata_ops_pipeline.py). Kiểm tra nhanh:

```powershell
docker compose exec -T airflow airflow dags list
docker compose exec -T airflow airflow dags list-import-errors
docker compose logs --tail=100 airflow | findstr ERROR
```

---

## 9. Dừng, reset và dựng lại

### Dừng tạm (giữ toàn bộ dữ liệu)

```powershell
docker compose stop
# hôm sau:
docker compose start
```

### Dừng và xóa container (vẫn giữ volume)

```powershell
docker compose down
```

### Reset sạch — làm lại từ đầu

> **CẢNH BÁO:** xóa toàn bộ HDFS, PostgreSQL, Hive metastore, flow NiFi, log Airflow.

```powershell
docker compose down -v
docker compose up -d
```

Sau reset, NiFi sẽ trống flow và Postgres sẽ chạy lại các script trong `postgres/init/`.

### Kiểm tra tài nguyên đang dùng

```powershell
docker system df
docker stats
```

---

## 10. Trạng thái dự án & Quy trình chạy trọn gói

| Phase | Nội dung | Trạng thái |
|---|---|---|
| 0 | Hạ tầng Docker Compose, healthcheck, volume, tài liệu khung | ✅ Đã verify 23/11/2026 |
| 1 | Lưu trữ phân tán HDFS + schema Postgres + flow NiFi + đối soát (`verify_storage.py`) | ✅ Đã verify 02/12/2026 |
| 2 | Xử lý phân tán Spark (Parquet Snappy + JDBC Postgres) + Catalog Hive (`bigdata.*`) | ✅ Đã verify 02/12/2026 |
| 3 | Điều phối Airflow (`LocalExecutor`, DAG `bigdata_ops_pipeline`, retry, audit) | ✅ Đã verify 02/12/2026 |
| 4 | Kiểm thử vận hành (`down -v`, fault-tolerance), benchmark & hồ sơ kiến trúc | ✅ Đã verify 03/12/2026 |

Quy trình chạy trọn gói từ đầu bằng `.\scripts\dev.ps1`:

```powershell
# 1. Khởi động hạ tầng và chờ 9/9 service healthy
.\scripts\dev.ps1 up

# 2. Khởi tạo HDFS + kiểm tra orders_raw + dựng & chạy flow NiFi
.\scripts\dev.ps1 init-hdfs
.\scripts\dev.ps1 init-pg
.\scripts\dev.ps1 setup-nifi

# 3. Chờ NiFi đẩy đủ 27/27 file lên HDFS (Queued=0), sau đó đối soát
python scripts/setup_nifi_flow.py --status
.\scripts\dev.ps1 verify

# 4. Khởi tạo database bigdata trên Hive và kích hoạt Airflow DAG end-to-end
.\scripts\dev.ps1 init-hive
.\scripts\dev.ps1 trigger-dag

# 5. Kiểm tra kết quả trên HDFS & HiveServer2
docker compose exec namenode hdfs dfs -ls -R /raw /warehouse
docker compose exec hive-server beeline -u jdbc:hive2://localhost:10000 -e "show databases; show tables in bigdata;"
```

---

## 11. Tài liệu liên quan

| File | Nội dung |
|---|---|
| [`README.md`](../README.md) | Tổng quan, quickstart, kết quả kiểm chứng toàn dự án |
| [`docs/KE_HOACH_XAY_DUNG.md`](KE_HOACH_XAY_DUNG.md) | Kế hoạch triển khai & vận hành (Phase 0–4) |
| [`docs/PHAN_CHIA_CONG_VIEC.md`](PHAN_CHIA_CONG_VIEC.md) | Phân công 5 thành viên theo 5 mảng công việc chính |
| [`docs/architecture.md`](architecture.md) | Kiến trúc công cụ, luồng vận hành, nguyên tắc thiết kế |
| [`docs/architecture.drawio`](architecture.drawio) | Sơ đồ kiến trúc 5 tầng (mở bằng draw.io / diagrams.net) |
| [`docs/architecture.png`](architecture.png) | Ảnh sơ đồ kiến trúc 5 tầng |
| [`docs/benchmark.md`](benchmark.md) | Số liệu benchmark lưu trữ, thời gian chạy và scale worker |
| [`docs/DEMO_SCRIPT.md`](DEMO_SCRIPT.md) | Kịch bản demo trực tiếp 5 Web UI cho 5 thành viên |
| [`docs/runbook.md`](runbook.md) | Vận hành, sự cố nâng cao, backup |
| [`docs/data_dictionary.md`](data_dictionary.md) | Đặc tả workload kiểm tải & cấu trúc lưu trữ kỹ thuật |

Nếu vẫn lỗi, thu thập thông tin sau rồi gửi lại:

```powershell
docker compose ps
docker compose logs --tail=200 <service-lỗi>
docker version
```
