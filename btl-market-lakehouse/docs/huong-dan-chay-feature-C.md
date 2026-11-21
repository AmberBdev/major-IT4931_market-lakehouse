# Hướng dẫn chạy feature/C-batch

> Dành cho đầu mối C. Tài liệu này gồm: kết quả review code, công cụ cần chuẩn bị,
> và các bước chạy từ local đến Spark/MinIO/Airflow.
>
> Branch làm việc: `feature/C-batch`.
> Máy hiện tại: **không đủ tài nguyên chạy Spark/full stack**; ưu tiên chạy local.

## 1. Kết luận nhanh

- Local demo: chạy được ngay, không cần Java/Spark/MinIO.
- Spark local: cần Java 17 + Spark 3.5.1 + Python khớp phiên bản.
- Spark + MinIO: cần thêm `hadoop-aws`, AWS SDK bundle, MinIO bucket `lake`.
- Airflow: cần Airflow 2.8+, provider Apache Spark, `spark-submit` và `pytest`
  trong môi trường Airflow.
- Đã sửa một lỗi chặn: `silver_to_gold.py` trước đây đọc silver trades nhưng lại
  group theo `window_start` (cột của bars). Hiện job đã tự aggregate trades thành
  nến 1 phút rồi mới tính daily.

## 2. Review code feature/C

### 2.1. Điểm đã kiểm tra

| Hạng mục | Kết quả |
|---|---|
| `pytest batch/tests` | 4 test pass |
| `python -m compileall batch` | pass |
| `python batch/run_local_batch.py` | pass, sinh 1.833 silver trades, 273 daily rows |
| DAG import khi không có Airflow | pass |
| Spark job thật | chưa chạy được trên máy hiện tại |

### 2.2. Các lỗi đã sửa

1. **Lỗi chặn P0 - `silver_to_gold.py`**
   - Trước: `silver.groupBy("symbol", F.to_date("window_start"))`, nhưng silver là
     trades, không có `window_start/open/high/low/close/vwap`.
   - Sau: aggregate trades thành nến 1 phút (`date_trunc("minute", event_time_ts)`)
     rồi mới tính daily. Batch không còn phụ thuộc output streaming của B.
2. **Thiếu package khi chạy gold**
   - README trước chỉ thêm `hadoop-aws` cho job bronze.
   - Đã thêm `--packages org.apache.hadoop:hadoop-aws:3.3.4` cho job gold.
3. **Sai múi giờ**
   - Đã set `spark.sql.session.timeZone=UTC` trong `spark_session.py`.
4. **Null key**
   - Đã lọc `trade_id`, `event_time`, `symbol` null trong `bronze_to_silver.py`.
5. **MinIO HTTP**
   - Đã set `fs.s3a.connection.ssl.enabled=false` khi endpoint bắt đầu bằng `http://`.

### 2.3. Điểm còn cần lưu ý

| Mức | Vấn đề | Cách xử lý |
|---|---|---|
| P1 | Chưa có integration test Spark | Chạy tay 3 job trên máy có Java/Spark trước khi báo cáo |
| P1 | `--rates` trong DAG là bắt buộc | Phải có rates trong bronze hoặc bỏ `--rates` khi chưa có |
| P1 | Airflow image cần `spark-submit` + `pytest` | Cài Spark client/pytest hoặc đổi task quality |
| P2 | `mode=append` không dedupe với silver cũ | Dùng `overwrite` cho demo; production cần merge/upsert |
| P2 | `batch/schemas.py` copy schema của A | Khi tích hợp, đối chiếu lại `contracts/schemas/trade.schema.json` |
| P2 | Correlation/ML chạy pandas trên driver | Chấp nhận cho BTL; dữ liệu lớn cần Spark native |
| P3 | KMeans k=3 cần đủ symbol/feature | Kiểm tra số symbol trước khi chạy |

## 3. Công cụ cần chuẩn bị

### 3.1. Chạy local (bắt buộc)

| Công cụ | Phiên bản gợi ý | Ghi chú |
|---|---|---|
| Python | 3.10 hoặc 3.11 | Repo đang dùng 3.10 |
| pip | mới nhất | |
| pandas | >= 2.2 | |
| pyarrow | >= 15 | Đọc/ghi Parquet |
| numpy | >= 1.26 | |
| pytest | >= 8 | |
| Git | bất kỳ | Checkout branch |

Không cần cài `pyspark`, `airflow`, `boto3` cho local demo.

### 3.2. Chạy Spark (khi có máy đủ tài nguyên)

| Công cụ | Phiên bản gợi ý | Ghi chú |
|---|---|---|
| Java JDK | 17 | Spark 3.5 hỗ trợ Java 17 |
| Apache Spark | 3.5.1 bin-hadoop3 | Có `spark-submit` |
| Python cho Spark | 3.10/3.11 | Khớp `PYSPARK_PYTHON` |
| Hadoop AWS | 3.3.4 | Chỉ cần khi đọc/ghi `s3a://` |
| AWS SDK bundle | 1.12.262 | Thêm nếu thiếu class S3A |
| Maven/Ivy internet | có | Lần đầu tải package |

### 3.3. MinIO / S3 (khi chạy đường S3A)

| Công cụ | Ghi chú |
|---|---|
| MinIO server | Container hoặc binary |
| MinIO client `mc` | Tạo bucket/upload sample |
| Bucket `lake` | Mặc định trong code và DAG |
| Endpoint | `http://localhost:9000` nếu Spark chạy host |

### 3.4. Airflow (tùy chọn)

| Công cụ | Ghi chú |
|---|---|
| Airflow | 2.8+ |
| `apache-airflow-providers-apache-spark` | Cho `SparkSubmitOperator` |
| `spark-submit` | Phải có trong PATH của worker |
| `pytest` | Task `data_quality_checks` dùng pytest |
| Connection `spark_default` | Trỏ tới Spark master hoặc `local[*]` |

### 3.5. Tài nguyên tối thiểu

| Chế độ chạy | RAM | Đĩa trống | Kết luận với 4 GB RAM |
|---|---|---|---|
| Local demo (`pytest` + `run_local_batch.py`) | 1-2 GB | 500 MB | ✅ Thoải mái |
| Spark local `file:///` + sample 240 dòng | 4 GB (mức tối thiểu) | 3-5 GB | ⚠️ Đủ nếu ép cấu hình bên dưới |
| Spark + MinIO `s3a://` | 6-8 GB | 8 GB | ⚠️ Rất sát, nên nâng RAM |
| Airflow + Spark + MinIO | 8-16 GB | 20-30 GB | ❌ Không đủ |

Với máy **4 GB RAM**, Spark local phải chạy 2 luồng và giới hạn bộ nhớ. Không dùng
`local[*]` vì sẽ cấp phát quá nhiều Python worker:

```bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export PYSPARK_PYTHON=python3
export PYSPARK_DRIVER_PYTHON=python3

spark-submit --master 'local[2]' \
  --conf spark.driver.memory=1g \
  --conf spark.executor.memory=1g \
  batch/jobs/bronze_to_silver.py \
  --bronze file:///tmp/btl-lake/bronze/trades \
  --silver file:///tmp/btl-lake/silver/trades
```

Làm tương tự cho `silver_to_gold.py` và `train_kmeans.py`. Dùng sample của
`scripts/generate_samples.py`, không chạy đồng thời MinIO/Airflow.

Lưu ý: trở ngại lớn hơn RAM là **đĩa**. Java ~300 MB, Spark ~400 MB lúc tải nhưng
~1,2 GB sau giải nén, cộng Maven cache `hadoop-aws` ~200 MB: cần ít nhất 3-5 GB trống.
Máy hiện tại có **~4,6 GB RAM available** và chỉ **~2,2 GB đĩa trống**, chưa có Java
và `spark-submit`, nên vẫn chỉ chạy được local.

## 4. Chạy local - làm trước, không cần Spark

### 4.1. Vào branch và tạo môi trường

```bash
cd "/media/zaibachkhoa/education/GenAI 2025/Lưu trữ và xử lí dữ liệu lớn/btl-market-lakehouse"
git checkout feature/C-batch

python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install pandas pyarrow numpy pytest
```

### 4.2. Chạy test

```bash
python -m pytest batch/tests -q
```

Kỳ vọng: `4 passed`.

### 4.3. Chạy batch local

```bash
python batch/run_local_batch.py
```

Kỳ vọng:

```json
{
  "silver_trades": 1833,
  "daily_rows": 273,
  "correlation_pairs": 78,
  "ml_feature_rows": 20,
  "yield_curve_rows": 30,
  "output_dir": ".../data/batch"
}
```

### 4.4. Kiểm tra output

```bash
find data/batch -maxdepth 3 -type f | sort
python3 - <<'PY'
import pandas as pd
for path in [
    "data/batch/gold/daily_bars.csv",
    "data/batch/gold/correlation_matrix.csv",
    "data/batch/gold/ml_features.csv",
    "data/batch/gold/yield_curve.csv",
]:
    frame = pd.read_csv(path)
    print(path, frame.shape)
PY
```

Output phải có đủ 4 file gold và file `data/batch/silver/trades.jsonl`.

### 4.5. Chạy demo chung (tùy chọn)

```bash
make demo
make verify
```

Lệnh này kiểm tra thêm pipeline dùng chung, không thay thế batch local.

## 5. Chạy Spark với local filesystem - nên thử trước MinIO

Mục đích: kiểm tra 3 job Spark mà không cần MinIO/S3A.

### 5.1. Cài Java và Spark

Ubuntu/Debian:

```bash
sudo apt update
sudo apt install -y openjdk-17-jdk-headless wget
java -version
```

Cài Spark 3.5.1:

```bash
cd /opt
sudo wget https://archive.apache.org/dist/spark/spark-3.5.1/spark-3.5.1-bin-hadoop3.tgz
sudo tar -xzf spark-3.5.1-bin-hadoop3.tgz
sudo ln -sfn /opt/spark-3.5.1-bin-hadoop3 /opt/spark

export SPARK_HOME=/opt/spark
export PATH="$SPARK_HOME/bin:$PATH"
export PYSPARK_PYTHON=python3
spark-submit --version
```

Nếu không có quyền `sudo`, giải nén vào thư mục home và trỏ `SPARK_HOME` tương ứng.

### 5.2. Sinh sample

```bash
cd "/media/zaibachkhoa/education/GenAI 2025/Lưu trữ và xử lí dữ liệu lớn/btl-market-lakehouse"
source .venv/bin/activate
python scripts/generate_samples.py
```

Lệnh tạo `contracts/samples/*.jsonl`. Không commit các file generated này.

### 5.3. Chuẩn bị bronze local

```bash
rm -rf /tmp/btl-lake
mkdir -p /tmp/btl-lake/bronze/trades /tmp/btl-lake/bronze/rates

cp contracts/samples/*.trades.jsonl /tmp/btl-lake/bronze/trades/
cp contracts/samples/rates.ticks.jsonl /tmp/btl-lake/bronze/rates/
```

### 5.4. Bronze -> silver

```bash
spark-submit --master 'local[*]' \
  batch/jobs/bronze_to_silver.py \
  --bronze file:///tmp/btl-lake/bronze/trades \
  --silver file:///tmp/btl-lake/silver/trades
```

Kiểm tra:

```bash
find /tmp/btl-lake/silver/trades -maxdepth 3 -type f | head
```

### 5.5. Silver -> gold

```bash
spark-submit --master 'local[*]' \
  batch/jobs/silver_to_gold.py \
  --silver file:///tmp/btl-lake/silver/trades \
  --gold file:///tmp/btl-lake/gold \
  --rates file:///tmp/btl-lake/bronze/rates
```

Kỳ vọng có các thư mục:

```text
/tmp/btl-lake/gold/daily_bars/
/tmp/btl-lake/gold/correlation_matrix/
/tmp/btl-lake/gold/ml_features/
/tmp/btl-lake/gold/yield_curve/
```

Kiểm tra bằng pandas:

```bash
python3 - <<'PY'
import pandas as pd
for path in [
    "/tmp/btl-lake/gold/daily_bars",
    "/tmp/btl-lake/gold/correlation_matrix",
    "/tmp/btl-lake/gold/ml_features",
    "/tmp/btl-lake/gold/yield_curve",
]:
    frame = pd.read_parquet(path)
    print(path, frame.shape)
    print(frame.head(3).to_string(index=False))
PY
```

### 5.6. Train KMeans

```bash
spark-submit --master 'local[*]' \
  batch/jobs/train_kmeans.py \
  --gold file:///tmp/btl-lake/gold \
  --k 3 \
  --evaluate
```

Kỳ vọng: có `/tmp/btl-lake/gold/asset_clusters/` và dòng `silhouette=...`.

### 5.7. Nếu lỗi

| Lỗi | Nguyên nhân | Xử lý |
|---|---|---|
| `JAVA_HOME is not set` | Chưa export Java | `export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64` |
| `Python worker failed` | Sai Python | `export PYSPARK_PYTHON=python3` |
| `Path does not exist` | Sai đường dẫn | Kiểm tra `/tmp/btl-lake/...` |
| `cannot resolve window_start` | Chưa dùng code đã sửa | Checkout đúng `feature/C-batch` mới |
| `No FileSystem for scheme s3a` | Thiếu hadoop-aws | Chỉ dùng local FS hoặc thêm `--packages` |

## 6. Chạy với MinIO

Chỉ làm sau khi local Spark đã pass.

### 6.1. Khởi động MinIO

```bash
docker run -d --name btl-minio \
  -p 9000:9000 -p 9001:9001 \
  -e MINIO_ROOT_USER=minioadmin \
  -e MINIO_ROOT_PASSWORD=minioadmin \
  -v btl_minio_data:/data \
  minio/minio server /data --console-address ":9001"
```

Console: `http://localhost:9001`.

### 6.2. Tạo bucket và upload sample

```bash
docker run --rm --network host \
  -v "$PWD/contracts/samples:/samples:ro" \
  --entrypoint /bin/sh minio/mc -c '
    mc alias set local http://127.0.0.1:9000 minioadmin minioadmin &&
    mc mb --ignore-existing local/lake &&
    mc cp /samples/*.trades.jsonl local/lake/bronze/trades/ &&
    mc cp /samples/rates.ticks.jsonl local/lake/bronze/rates/ &&
    mc ls -r local/lake/bronze
  '
```

### 6.3. Chạy bronze -> silver

```bash
spark-submit --master 'local[*]' \
  --packages org.apache.hadoop:hadoop-aws:3.3.4 \
  batch/jobs/bronze_to_silver.py \
  --bronze s3a://lake/bronze/trades \
  --silver s3a://lake/silver/trades \
  --minio-endpoint http://127.0.0.1:9000 \
  --access-key minioadmin \
  --secret-key minioadmin
```

### 6.4. Chạy silver -> gold

```bash
spark-submit --master 'local[*]' \
  --packages org.apache.hadoop:hadoop-aws:3.3.4 \
  batch/jobs/silver_to_gold.py \
  --silver s3a://lake/silver/trades \
  --gold s3a://lake/gold \
  --rates s3a://lake/bronze/rates \
  --minio-endpoint http://127.0.0.1:9000 \
  --access-key minioadmin \
  --secret-key minioadmin
```

Nếu gặp `NoClassDefFoundError` liên quan AWS SDK, thêm package:

```bash
--packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262
```

### 6.5. Train KMeans

```bash
spark-submit --master 'local[*]' \
  --packages org.apache.hadoop:hadoop-aws:3.3.4 \
  batch/jobs/train_kmeans.py \
  --gold s3a://lake/gold \
  --k 3 \
  --evaluate \
  --minio-endpoint http://127.0.0.1:9000 \
  --access-key minioadmin \
  --secret-key minioadmin
```

### 6.6. Kiểm tra trên MinIO

```bash
docker run --rm --network host --entrypoint /bin/sh minio/mc -c '
  mc alias set local http://127.0.0.1:9000 minioadmin minioadmin &&
  mc ls -r local/lake/gold
'
```

## 7. Chạy Airflow

Chỉ làm khi đã có Spark master/worker hoặc Spark local và Airflow riêng.

### 7.1. Chuẩn bị môi trường

```bash
export AIRFLOW_HOME="$PWD/.airflow"
export MARKET_PROJECT_DIR="$PWD"
export MINIO_ENDPOINT="http://127.0.0.1:9000"
export MINIO_ACCESS_KEY="minioadmin"
export MINIO_SECRET_KEY="minioadmin"
export SPARK_HOME="/opt/spark"
export PATH="$SPARK_HOME/bin:$PATH"
```

Cài Airflow (nếu chưa có):

```bash
pip install "apache-airflow==2.9.2" \
  apache-airflow-providers-apache-spark pytest
airflow db migrate
```

### 7.2. Copy DAG

```bash
mkdir -p "$AIRFLOW_HOME/dags"
cp batch/dags/market_lakehouse_dag.py "$AIRFLOW_HOME/dags/"
airflow dags list | grep market_lakehouse
```

### 7.3. Tạo connection Spark

Với Spark master:

```bash
airflow connections add spark_default \
  --conn-type spark \
  --conn-host spark://127.0.0.1 \
  --conn-port 7077
```

Với Spark local, có thể dùng host `local[*]` nếu môi trường Airflow cho phép.
Kiểm tra trong UI Airflow: Admin -> Connections -> `spark_default`.

### 7.4. Trigger DAG

```bash
airflow dags trigger market_lakehouse_batch
airflow tasks list market_lakehouse_batch
```

Thứ tự task:

```text
bronze_to_silver -> silver_to_gold -> train_asset_clusters -> data_quality_checks
```

### 7.5. Lưu ý Airflow

- `data_quality_checks` cần `pytest` trong môi trường Airflow.
- `SparkSubmitOperator` cần `spark-submit` trong PATH của worker.
- DAG luôn truyền `--rates s3a://lake/bronze/rates.ticks`; nếu chưa có rates,
  job gold sẽ lỗi. Hãy upload rates hoặc sửa DAG bỏ `--rates`.
- Nếu dùng Airflow trong Docker, `MARKET_PROJECT_DIR` phải là đường dẫn đã mount
  (ví dụ `/opt/app`), không phải đường dẫn host.

## 8. Checklist trước khi báo cáo

- [ ] `pytest batch/tests` pass.
- [ ] `python batch/run_local_batch.py` sinh đủ 4 file gold.
- [ ] Spark local: bronze -> silver -> gold -> KMeans chạy hết.
- [ ] MinIO: bucket `lake`, có `bronze/`, `silver/`, `gold/`.
- [ ] Airflow: DAG import được, trigger chạy đủ 4 task.
- [ ] `silver_to_gold` không còn lỗi `window_start`.
- [ ] Ghi lại số dòng silver/daily/correlation/ML.
- [ ] Chụp màn hình Airflow/Spark UI nếu có.
- [ ] Ghi rõ giới hạn: máy hiện tại chưa chạy Spark/full stack.

## 9. Lệnh tóm tắt

Local:

```bash
git checkout feature/C-batch
source .venv/bin/activate
python -m pytest batch/tests -q
python batch/run_local_batch.py
```

Spark local:

```bash
mkdir -p /tmp/btl-lake/bronze/trades /tmp/btl-lake/bronze/rates
cp contracts/samples/*.trades.jsonl /tmp/btl-lake/bronze/trades/
cp contracts/samples/rates.ticks.jsonl /tmp/btl-lake/bronze/rates/

spark-submit --master 'local[*]' batch/jobs/bronze_to_silver.py \
  --bronze file:///tmp/btl-lake/bronze/trades \
  --silver file:///tmp/btl-lake/silver/trades

spark-submit --master 'local[*]' batch/jobs/silver_to_gold.py \
  --silver file:///tmp/btl-lake/silver/trades \
  --gold file:///tmp/btl-lake/gold \
  --rates file:///tmp/btl-lake/bronze/rates

spark-submit --master 'local[*]' batch/jobs/train_kmeans.py \
  --gold file:///tmp/btl-lake/gold --k 3 --evaluate
```

MinIO: thêm `--packages org.apache.hadoop:hadoop-aws:3.3.4` và các tham số
`--minio-endpoint/--access-key/--secret-key` như mục 6.
