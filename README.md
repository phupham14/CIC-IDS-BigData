# CIC-IDS-BigData

Big Data pipeline lưu trữ và xử lý dữ liệu network traffic quy mô lớn (bộ **CIC-IDS2017**, ~2.8 triệu flow) bằng **Hadoop HDFS, Hive và Apache Spark**, chạy hoàn toàn trên Docker.

```
CSV gốc ──► HDFS (/raw, /cleaned) ──┬──► Hive  (bảng raw + partition theo attack_type)
                                    │
                                    └──► Spark (cleaning ─► transform ─► analytics)
                                              │
                                              └──► HDFS /processed (Parquet + CSV) ──► Hive tables / CSV kết quả
```

## Mục lục
- [Cấu trúc thư mục](#cấu-trúc-thư-mục)
- [Yêu cầu & chuẩn bị dữ liệu](#yêu-cầu--chuẩn-bị-dữ-liệu)
- [Chạy nhanh bằng `run_pipeline.sh`](#chạy-nhanh-bằng-run_pipelinesh)
- [Web UI](#web-ui)
- [Dữ liệu trên HDFS & Hive tables](#dữ-liệu-trên-hdfs--hive-tables)
- [Spark jobs](#spark-jobs)
- [Chất lượng dữ liệu & kiểm thử](#chất-lượng-dữ-liệu--kiểm-thử)
- [Benchmark](#benchmark)
- [Giám sát & chịu lỗi](#giám-sát--chịu-lỗi)
- [Chạy thủ công từng bước](#chạy-thủ-công-từng-bước)
- [Lưu ý về dữ liệu](#lưu-ý-về-dữ-liệu)
- [Xử lý lỗi thường gặp](#xử-lý-lỗi-thường-gặp)
- [Tắt / dọn dẹp](#tắt--dọn-dẹp)

---

## Cấu trúc thư mục

```
CIC-IDS-BigData/
├── run_pipeline.sh            # Dựng lại toàn bộ pipeline bằng 1 lệnh
├── visualization/             # Module trực quan hóa dữ liệu
│   ├── report.ipynb           # Jupyter Notebook phân tích
│   └── figures/               # hình ảnh 
├── data/
│   ├── data_cleaning.py       # Làm sạch cơ bản bằng pandas -> data/cleaned_data/
│   ├── raw_data/              # (tự đặt) 8 file CSV gốc - không commit
│   └── cleaned_data/          # (sinh ra) CSV đã làm sạch - không commit
├── hdfs/
│   ├── docker-compose.yml     # Hadoop (2 DataNode) + Hive + Spark + History Server + Jupyter
│   ├── hadoop.env.example     # Cấu hình Hadoop/Hive (copy thành hadoop.env)
│   └── hdfs_setup.sh          # Tạo cấu trúc thư mục trên HDFS
├── hive/
│   ├── create_tables.hql      # Bảng raw (external) + bảng partition theo attack_type
│   └── queries.hql            # Các truy vấn phân tích HiveQL
├── spark/
│   ├── Dockerfile             # Image chung cho spark-master / worker / jupyter
│   ├── conf/spark-defaults.conf
│   ├── config.py              # SparkSession + hằng số đường dẫn HDFS
│   ├── schema.py              # Schema 79 cột + map label -> attack_category
│   ├── dimensions.py          # Bảng dimension (port -> service, attack category)
│   ├── ingest_raw.py          # Upload CSV gốc lên HDFS /raw/<day>/
│   ├── cleaning_rules.py      # Các bước cleaning dạng hàm (dùng chung với tests)
│   ├── cleaning.py            # Cleaning bằng PySpark
│   ├── features.py            # Các hàm feature engineering (dùng chung với tests)
│   ├── transform.py           # Feature engineering, ghi Parquet/CSV, đăng ký Hive tables
│   ├── quality_checks.py      # Kiểm tra chất lượng dữ liệu sau transform
│   ├── analytics.py           # 15 truy vấn Spark SQL
│   ├── smoke_test.py          # Kiểm tra Spark đọc được HDFS + Hive
│   └── reports/               # (sinh ra) report JSON + kết quả analytics dạng CSV
├── tests/                     # Unit test (pytest + Spark local)
└── benchmark/
    ├── run_benchmark.sh       # Chạy toàn bộ benchmark
    ├── prepare_samples.py     # Tạo dữ liệu 10%..400%
    ├── tasks.py               # Tác vụ B1 cài đặt bằng pandas và PySpark
    ├── bench_*.py             # B1-B4, B5 (bench_spark_optimization.py)
    ├── sql_queries.py         # Bộ truy vấn chung cho Hive và Spark SQL
    ├── fault_tolerance.py     # B6: kill worker / DataNode giữa job (chạy trên host)
    ├── fault_tolerance_*.py   # Job Spark dùng cho B6
    ├── summarize.py           # Gộp kết quả -> benchmark_summary.csv
    └── results/               # (sinh ra) kết quả đo
```

## Yêu cầu & chuẩn bị dữ liệu

| Thành phần | Ghi chú |
|---|---|
| Docker Desktop + Docker Compose v2 | Cấp cho Docker **≥ 8 GB RAM** (cluster có 11 container) |
| Python 3.x + `pandas`, `numpy` | Cho bước làm sạch bằng pandas: `pip install pandas numpy` |
| Git Bash (Windows) hoặc bash (Linux/macOS) | Để chạy `run_pipeline.sh` |

**Dữ liệu:** tải bộ **MachineLearningCSV** của CIC-IDS2017 (8 file, ~850 MB) từ trang của [Canadian Institute for Cybersecurity](https://www.unb.ca/cic/datasets/ids-2017.html) và giải nén vào `data/raw_data/`:

```
data/raw_data/
├── Monday-WorkingHours.pcap_ISCX.csv
├── Tuesday-WorkingHours.pcap_ISCX.csv
├── Wednesday-workingHours.pcap_ISCX.csv
├── Thursday-WorkingHours-Morning-WebAttacks.pcap_ISCX.csv
├── Thursday-WorkingHours-Afternoon-Infilteration.pcap_ISCX.csv
├── Friday-WorkingHours-Morning.pcap_ISCX.csv
├── Friday-WorkingHours-Afternoon-PortScan.pcap_ISCX.csv
└── Friday-WorkingHours-Afternoon-DDos.pcap_ISCX.csv
```

> Tên file phải bắt đầu bằng thứ trong tuần (Monday...Friday) vì `ingest_raw.py` dùng nó để xếp vào `/raw/<day>/`.

---

## Chạy nhanh bằng `run_pipeline.sh`

Từ thư mục gốc repo (Git Bash trên Windows):

```bash
./run_pipeline.sh                    # chạy toàn bộ (~10-12 phút)
./run_pipeline.sh --from spark       # chạy từ một bước trở đi
./run_pipeline.sh --only analytics   # chỉ chạy một bước
```

| Bước | Việc làm |
|---|---|
| `cluster` | Tạo `hdfs/hadoop.env` nếu chưa có, build image Spark, `docker compose up -d`, chờ HDFS / DataNode / Hive metastore / 2 Spark worker sẵn sàng |
| `pandas` | Chạy `data/data_cleaning.py` (bỏ qua nếu `data/cleaned_data/` đã có file) |
| `hdfs` | Chạy `hdfs_setup.sh`, upload `cleaned_data/*.csv` lên `/cic-ids2017/cleaned/` |
| `hive` | Chạy `hive/create_tables.hql` (log: `spark/reports/hive_create_tables.log`) |
| `spark` | `ingest_raw.py` → `cleaning.py` → `transform.py` → `quality_checks.py` |
| `analytics` | `analytics.py` (15 truy vấn Spark SQL) |

Mọi bước đều **idempotent** – chạy lại không làm trùng dữ liệu. Bước nào lỗi script sẽ dừng và báo đỏ.

## Web UI

| Service | URL |
|---|---|
| HDFS NameNode | http://localhost:9870 |
| HDFS DataNode 1 / 2 | http://localhost:9864 · http://localhost:9865 |
| YARN ResourceManager (job MapReduce của Hive) | http://localhost:8088 |
| Spark Master (xem worker, application) | http://localhost:8080 |
| Spark Worker 1 / 2 | http://localhost:8081 · http://localhost:8082 |
| Spark job đang chạy | http://localhost:4040 |
| Spark History Server (job đã chạy xong) | http://localhost:18080 |
| JupyterLab (không cần token) | http://localhost:8888 |
| HiveServer2 (JDBC) | `jdbc:hive2://localhost:10000` |

Trong notebook Jupyter:

```python
from config import get_spark
spark = get_spark()
spark.table("cic_ids2017.flows").groupBy("attack_category").count().show()
```

---

## Dữ liệu trên HDFS & Hive tables

```
/spark-events/                            # Event log của mọi Spark job (History Server đọc)
/cic-ids2017/
├── raw/<monday..friday>/*.csv            # CSV gốc (ingest_raw.py)
├── cleaned/*.csv                         # CSV làm sạch bằng pandas (Hive: network_traffic_raw)
└── processed/
    ├── cleaned_spark/day=<day>/          # Output cleaning.py (Parquet)
    ├── flows/attack_category=<cat>/      # Output transform.py (Parquet)
    ├── flows_csv/attack_category=<cat>/  # Cùng dữ liệu dạng CSV (benchmark CSV vs Parquet)
    ├── dim_port_service/
    ├── dim_attack_category/
    └── analytics/<query>/                # Kết quả analytics.py
/cic-ids2017/benchmark/raw_pXXX/          # Dữ liệu mẫu 10%..400% (prepare_samples.py, 1 bản sao)
```

Database `cic_ids2017`:

| Table | Tạo bởi | Mô tả |
|---|---|---|
| `network_traffic_raw` | `create_tables.hql` | External table trên `/cleaned`, 79 cột |
| `network_traffic_partitioned` | `create_tables.hql` | Parquet, 24 cột, partition theo `attack_type` (nhãn gốc) |
| `flows` | `transform.py` | Parquet, dữ liệu đã xử lý + feature, partition theo `attack_category` |
| `flows_csv` | `transform.py` | Giống `flows` nhưng lưu dạng CSV |
| `dim_port_service` | `transform.py` | `destination_port` → `service`, `service_group` |
| `dim_attack_category` | `transform.py` | Mô tả + mức độ nghiêm trọng của nhóm tấn công |

Các bảng đọc được từ **cả Hive lẫn Spark SQL** (dùng chung Hive metastore).

**Execution engine:** Hive chạy MapReduce trên **YARN** (`mapreduce.framework.name=yarn` trong `hadoop.env`), mỗi truy vấn là một application trên ResourceManager. Spark dùng **Spark Standalone** cluster manager (1 master + 2 worker), không chạy qua YARN.

---

## Spark jobs

| Script | Input | Output | Thời gian* |
|---|---|---|---|
| `ingest_raw.py` | `data/raw_data/*.csv` (local) | `/raw/<day>/` | ~30 s |
| `cleaning.py` | `/raw/` | `/processed/cleaned_spark/`, `reports/cleaning_report.json` | ~4-5 phút |
| `transform.py` | `/processed/cleaned_spark/` | `/processed/flows*`, `dim_*`, Hive tables, `reports/transform_report.json` | ~3-4 phút |
| `quality_checks.py` | Hive `flows`, `flows_csv`, `dim_attack_category`, `/processed/cleaned_spark/` | `reports/quality_report.json` | ~2 phút |
| `analytics.py` | Hive `flows`, `dim_*` | `/processed/analytics/`, `reports/analytics/*.csv`, `reports/analytics_timings.json` | ~2 phút |

\* Trên 2 worker × 2 core × 3 GB.

**Cleaning** (`cleaning.py`): kiểm tra header từng file với schema tường minh → gắn `source_file`, `day`, `session`, `seq_index` (vị trí dòng trong file gốc) → chuẩn hóa label (sửa ký tự lỗi encoding) và map sang 9 `attack_category` → Infinity/NaN thành null rồi loại → loại giá trị âm vô lý → loại duplicate trên toàn dataset.

| Bước | Số dòng |
|---|---|
| Raw | 2,830,743 |
| Sau loại null/inf | 2,827,876 |
| Sau loại giá trị âm | 2,827,761 |
| Sau loại duplicate | **2,520,691** |

**Transform** (`transform.py`): loại 8 cột hằng số → feature thời gian giả lập (`time_bucket`, `pseudo_hour`, `pseudo_time`) → feature mạng (`port_range`, `service` qua JOIN dimension) → feature lưu lượng (`bytes_per_packet`, `fwd_bwd_packet_ratio`, `fwd_bytes_share`, `has_response`...) → ghi Parquet (~350 MB) và CSV không header (1.2 GB) → đăng ký Hive tables.

**Analytics** (`analytics.py`) – 15 truy vấn, chạy riêng được: `spark-submit analytics.py <tên query> ...`

| Nhóm | Query |
|---|---|
| Phân bố | `dist_label`, `dist_category`, `dist_day` |
| Thời gian | `temporal_bucket_overview`, `temporal_bucket_category`, `temporal_label_timeline`, `temporal_hourly` |
| Mạng | `network_top_ports`, `network_ports_per_attack`, `network_port_range`, `network_port_diversity`, `network_service_group` |
| So sánh | `compare_label_profile`, `compare_vs_benign`, `compare_tcp_flags` |

---

## Chất lượng dữ liệu & kiểm thử

**1. Kiểm tra chất lượng dữ liệu** (`spark/quality_checks.py`) – chạy tự động ở cuối bước `spark` của `run_pipeline.sh`, trên dữ liệu thật. Có check mức `error` thất bại → script thoát mã 1 → pipeline dừng, không chạy analytics trên dữ liệu sai.

| Loại | Check |
|---|---|
| Theo dòng (đếm số dòng vi phạm) | Cột bắt buộc không null; không còn NaN/Infinity; thời gian, tốc độ, số gói tin không âm; `destination_port` ∈ [0, 65535]; label thuộc 15 nhãn; `attack_category` và `is_attack` khớp với label; `time_bucket` ∈ [0, 99]; `pseudo_minute` nằm trong khung giờ của file; `total_packets`, `has_response`, `fwd_bytes_share` tính đúng |
| Toàn bảng | Có dữ liệu; `(source_file, seq_index)` duy nhất; không còn flow trùng; mọi `attack_category` có trong `dim_attack_category`; số dòng `flows` = `cleaned_spark` (JOIN không làm mất/nhân dòng); số dòng `flows_csv` = `flows` |
| Cảnh báo (`warn`, không chặn pipeline) | Đủ 9 nhóm tấn công; ≥ 50% flow có port nằm trong `dim_port_service` |

Kết quả ghi vào `spark/reports/quality_report.json`:

```powershell
docker exec jupyter spark-submit /opt/project/spark/quality_checks.py
```

**2. Unit test** (`tests/`, pytest + Spark local, không cần HDFS/Hive) – kiểm thử chính các hàm mà `cleaning.py` và `transform.py` dùng (`cleaning_rules.py`, `features.py`):

| File | Nội dung |
|---|---|
| `test_schema.py` | Schema 79 cột, chuẩn hóa tên cột, phát hiện header sai/thiếu cột, header 8 file CSV thật (nếu có `data/raw_data`), bảng tra cứu nhãn / port / khung giờ |
| `test_cleaning_rules.py` | `source_file`/`day`/`session`, `seq_index` đúng thứ tự, sửa label lỗi encoding, loại NaN/Infinity, loại giá trị âm (giữ sentinel `-1`), loại duplicate bỏ qua metadata |
| `test_features.py` | Thời gian giả lập (kể cả khung giờ riêng của file DDoS), biên `port_range`, JOIN không làm nhân dòng, chia cho 0 ở feature lưu lượng, phát hiện cột hằng số |
| `test_quality_checks.py` | Dữ liệu sạch qua hết các check; mỗi loại lỗi được cố ý tạo ra đều bị đúng check bắt được |

```powershell
docker exec -w /opt/project jupyter python3 -m pytest tests -q
```

58 test, khoảng 3 phút. Image đã có sẵn `pytest` (nếu container được tạo từ image cũ: `docker compose -f hdfs/docker-compose.yml build spark-master` rồi `up -d`).

---

## Benchmark

Chạy sau khi pipeline đã xong (cluster đang chạy), mất khoảng 2-3 giờ:

```bash
./benchmark/run_benchmark.sh                   # tất cả
./benchmark/run_benchmark.sh --only sql_hive   # một bước: prepare | b1_pandas | b1_spark | b4 | sql_spark | sql_hive | b5 | b6 | summarize
```

| Benchmark | Nội dung | Script |
|---|---|---|
| **B1** Pandas vs PySpark | `read_count`, `cleaning`, `groupby_count`, `label_profile` trên 10/25/50/75/100/200/400% dữ liệu | `bench_pandas.py`, `bench_spark_tasks.py` |
| **B2** CSV vs Parquet | 7 truy vấn trên `flows` (Parquet) và `flows_csv` (CSV), cả Hive và Spark | `bench_sql_spark.py`, `bench_sql_hive.py` |
| **B3** Hive vs Spark SQL | Cùng 7 truy vấn (count, group by, filter, partition filter, join, window, wide agg) | `sql_queries.py` |
| **B4** Scalability | `cleaning`, `label_profile` với 1 / 2 / 4 core trên 100% và 200% | `bench_spark_tasks.py --benchmark scalability` |
| **B5** Tối ưu Spark | AQE bật/tắt × `shuffle.partitions` 4/16/64/200; Broadcast Hash Join vs Sort-Merge Join; 5 truy vấn liên tiếp có/không `cache()`. Physical plan lưu ở `b5_physical_plans.txt` | `bench_spark_optimization.py` |
| **B6** Chịu lỗi | Kill Spark worker / HDFS DataNode giữa job, so thời gian + kết quả với lần chạy không lỗi (xem [Giám sát & chịu lỗi](#giám-sát--chịu-lỗi)) | `fault_tolerance.py` |

**Phương pháp đo:**
- Mỗi cấu hình chạy 1 lần warm-up (`run=0`, không tính) + 3 lần đo, báo cáo **median**. Không dùng `cache()` (trừ thí nghiệm cache của B5).
- Dữ liệu 200% / 400% = nhân bản dataset gốc 2 / 4 lần (`prepare_samples.py`), cùng một file cho cả 2 engine.
- pandas chạy trong container `jupyter` (cùng phần cứng với Spark), đọc từ docker volume `/bench_local`; **mỗi lần đo là 1 process riêng, giới hạn 10 GB RAM thật (RSS)** do process cha giám sát → vượt quá thì kill và ghi `oom`. (Không dùng `RLIMIT_AS` vì nó tính bộ nhớ ảo, khiến pandas bị báo hết RAM sớm dù RAM thật còn trống.)
- Spark B1: 2 executor × 2 core × 2 GB. Spark B4: executor 1 core × 1 GB, giới hạn bằng `spark.cores.max`.
- Hive: MapReduce on YARN, thời gian lấy từ `Time taken` của Hive (không tính khởi động CLI).
- CPU/RAM/network/disk I/O của các container được ghi ~3 giây/lần (resource utilization), mỗi kiểu chạy một file riêng và chỉ nối thêm: chạy đầy đủ → `docker_stats.csv`, `--only b5` → `docker_stats_b5.csv`, `--from b4` → `docker_stats_from_b4.csv`.

**Kết quả** (`benchmark/results/`):

| File | Nội dung |
|---|---|
| `benchmark_summary.csv` | **Dùng cho biểu đồ**: median/min/max theo cấu hình, peak memory, speedup/efficiency (B4) |
| `benchmark_results.csv` | Tất cả các lần đo |
| `samples.csv` | Số dòng và dung lượng từng mức dữ liệu |
| `docker_stats.csv` | CPU/RAM theo thời gian trong lần chạy B1–B4 (2 cột I/O để trống: lúc đó chưa thu) |
| `docker_stats_b5.csv` | CPU/RAM/IO trong lần chạy B5 |
| `b5_results.csv`, `b5_physical_plans.txt` | Số đo thô + physical plan của B5 |
| `b6_fault_tolerance.csv` | Số đo B6 (`config` = `baseline` hoặc `kill_<container>`, `status` = `ok` khi kết quả khớp baseline) |

> **Múi giờ khi đối chiếu:** `timestamp` trong `docker_stats*.csv` và `started_at` của `b2b3_sql_hive.csv`, `b6_fault_tolerance.csv` (chạy trên host) là giờ máy host; `started_at` của các file còn lại (chạy trong container) là giờ UTC → cộng độ lệch múi giờ (Việt Nam: +7 giờ).

---

## Giám sát & chịu lỗi

### Giám sát

| Công cụ | Xem gì |
|---|---|
| **Spark History Server** – http://localhost:18080 | DAG, stage, task, lượng shuffle, executor của mọi job **đã chạy xong** (pipeline, benchmark). Mỗi job ghi event log vào `hdfs:///spark-events` (`spark.eventLog.*` trong `spark-defaults.conf`) |
| Spark Master / job đang chạy – :8080 / :4040 | Worker còn sống, executor, tiến độ job hiện tại |
| YARN ResourceManager – :8088 | Job MapReduce của Hive |
| NameNode – :9870 | DataNode còn sống, block thiếu bản sao (`hdfs fsck /`) |
| `benchmark/results/docker_stats*.csv` | CPU / RAM / network / disk I/O từng container theo thời gian |

### Chịu lỗi

- **HDFS:** 2 DataNode (`datanode`, `datanode2`), `dfs.replication = 2` (trong `hadoop.env` cho Hive / `hdfs dfs`, và `spark-defaults.conf` cho Spark) → mỗi block có bản sao trên cả 2 DataNode. Kiểm tra: `docker exec namenode hdfs fsck /` phải báo `Under-replicated blocks: 0`.
- **Spark:** task lỗi được chạy lại trên executor khác; shuffle output mất cùng executor thì stage trước được tính lại (lineage). Master coi worker là chết sau 15 giây không có heartbeat (`spark.worker.timeout=15`).

**B6 – kiểm chứng bằng cách kill container giữa job** (`python benchmark/fault_tolerance.py`, chạy trên host, ~20 phút):

1. Chạy job bình thường 1 lần warm-up + 3 lần (**baseline**).
2. Chạy lại 3 lần, mỗi lần 5 giây sau khi job xong vòng 1/3 (task vòng 2 đang chạy) thì `docker kill` container mục tiêu.
3. So thời gian và kết quả (`rows` + checksum từ các cột số nguyên) với baseline → `ok` nếu khớp hoàn toàn.
4. Bật lại container, chờ cluster đủ 2 worker + 2 DataNode (healthy) rồi mới đo lần tiếp.

| Kịch bản | Job | Container bị kill | Baseline: median (min–max) | Có lỗi: median (min–max) | Kết quả |
|---|---|---|---|---|---|
| `worker` | 3 vòng repartition + groupBy + window (`fault_tolerance_worker.py`) | `spark-worker-2` | 57.8 s (45.6–63.3) | 78.1 s (54.3–176.8) | **3/3 đúng** (2,520,691 flow, checksum khớp) |
| `datanode` | 3 vòng quét 25 cột số của `flows` (`fault_tolerance_datanode.py`) | `datanode2` | 36.1 s (32.9–44.8) | 92.2 s (31.7–94.6) | **3/3 đúng** (2,520,691 dòng, checksum khớp) |

Sau mỗi lần kill, container được bật lại và cluster đủ 2 worker sau ~13 s, đủ 2 DataNode healthy sau ~37 s.

Điều quan sát được trong log (`benchmark/results/fault_tolerance.log`, log executor trên worker):

- **Kill worker:** driver phát hiện ngay (`Lost executor 0 ... worker lost: got disassociated`, `Shuffle files lost for host`), job chạy tiếp trên worker còn lại (2 core thay vì 4). Thời gian phụ thuộc lỗi rơi vào giai đoạn nào:
  - Đang ở **map stage** (lần 1, 2): chỉ các map task có output nằm trên worker chết được chạy lại (`Resubmitted ShuffleMapTask`) → chậm thêm vài chục giây.
  - Đang ở **reduce stage** (lần 3, 176.8 s): reduce task trên executor còn sống đang tải shuffle block từ executor đã chết → thử lại tới hết timeout mạng (stage báo lỗi sau 126.7 s) → `FetchFailedException` → Spark tính lại cả map stage lẫn reduce stage (`Resubmitting ShuffleMapStage 24 and 25`).
- **Kill DataNode:** NameNode chỉ coi DataNode là chết sau ~10 phút, nên vẫn trả về `datanode2` trong danh sách bản sao. HDFS client thử `datanode2`, lỗi kết nối (`Failed to connect to ...:9866`) rồi chuyển sang bản sao trên `datanode` → **không mất dữ liệu**. Khi lần kết nối bị treo tới hết `dfs.client.socket-timeout` (60 s – log cách nhau đúng 1 phút) thì job chậm thêm ~1 phút (lần 1, 2); lần 3 các kết nối đều bị từ chối ngay nên không chậm.

---

## Chạy thủ công từng bước

Dùng khi muốn hiểu / debug từng bước. Các lệnh chạy trong **PowerShell** tại thư mục `hdfs/`.

**1. Làm sạch bằng pandas**
```powershell
python ..\data\data_cleaning.py
```

**2. Khởi động cluster** (lần đầu cần `build`)
```powershell
Copy-Item hadoop.env.example hadoop.env   # nếu chưa có
docker compose build
docker compose up -d
docker ps                                 # phải thấy 13 container
docker exec namenode hdfs dfs -mkdir -p /spark-events   # thư mục event log, cần có trước Spark job đầu tiên
```

> `spark/conf/spark-defaults.conf` được **copy vào image** lúc build → sửa file này phải `docker compose build spark-master` rồi `docker compose up -d` mới có hiệu lực.

**3. Upload lên HDFS**
```powershell
docker exec namenode rm -rf /cleaned_data            # tránh lồng thư mục khi copy lần 2
docker cp ..\data\cleaned_data namenode:/cleaned_data
docker cp hdfs_setup.sh namenode:/hdfs_setup.sh
docker exec namenode bash -c "sed -i 's/\r$//' /hdfs_setup.sh && bash /hdfs_setup.sh"
docker exec namenode bash -c "hdfs dfs -put -f /cleaned_data/*.csv /cic-ids2017/cleaned/"
```

**4. Hive**
```powershell
docker cp ..\hive\create_tables.hql hive-server:/create_tables.hql
docker cp ..\hive\queries.hql hive-server:/queries.hql
docker exec -it hive-server hive -f /create_tables.hql
docker exec -it hive-server hive -f /queries.hql
```

**5. Spark**
```powershell
docker exec jupyter spark-submit /opt/project/spark/ingest_raw.py
docker exec jupyter spark-submit /opt/project/spark/cleaning.py
docker exec jupyter spark-submit /opt/project/spark/transform.py
docker exec jupyter spark-submit /opt/project/spark/quality_checks.py
docker exec jupyter spark-submit /opt/project/spark/analytics.py
```

> Repo được mount vào `/opt/project` trong các container Spark, nên sửa code trên máy là chạy được ngay, không cần `docker cp`.

---

## Lưu ý về dữ liệu

- **MachineLearningCSV không có `Source IP`, `Destination IP`, `Protocol`, `Timestamp`.** Network analysis dựa trên `destination_port` (+ service suy ra từ port).
- **Thời gian là giả lập.** `seq_index` là vị trí dòng trong file gốc; `pseudo_time` trải đều `seq_index` lên khung giờ của session. Thứ tự các đợt tấn công khớp với lịch CIC công bố, nhưng **giờ tuyệt đối không chính xác** (các đợt flood sinh nhiều dòng trong thời gian ngắn) → nên phân tích theo thứ tự / bucket tương đối.
- **Pandas vs Spark cleaning cho số dòng khác nhau** (2,572,640 vs 2,520,691, chênh lệch hoàn toàn ở BENIGN): pandas loại duplicate trong từng file, Spark loại trên toàn dataset.
- Partition trên HDFS dùng dạng `attack_category=dos/` (chuẩn Hive/Spark), không phải `dos/`.

## Xử lý lỗi thường gặp

| Lỗi | Nguyên nhân / cách sửa |
|---|---|
| `compose file ... hadoop.env: no such file` | Chưa có `hdfs/hadoop.env` → copy từ `hadoop.env.example` |
| `Not a file: hdfs://.../cleaned/cleaned_data` | `docker cp` lần 2 tạo thư mục lồng → xóa `/cic-ids2017/cleaned/*` và upload lại chỉ `*.csv` (bước 3) |
| `bash: $'\r': command not found` | File `.sh` bị CRLF → `sed -i 's/\r$//' <file>` (đã có `.gitattributes` để giữ LF) |
| `Path does not exist: hdfs://...` sau khi khởi động lại | Volume Docker đã bị xóa (`down -v`) → chạy lại `./run_pipeline.sh` |
| Hive job lỗi `Error: Java heap space` | Heap của task map/reduce quá nhỏ → kiểm tra `MAPRED_CONF_mapreduce_*_java_opts` trong `hadoop.env`, rồi `docker compose up -d` để tạo lại container |
| Log Hive có `job_local...` thay vì `Tracking URL = http://resourcemanager:8088/...` | Hive đang chạy local, chưa lên YARN → thiếu `MAPRED_CONF_mapreduce_framework_name=yarn` |
| Container restart liên tục | `docker logs <container>`; thường do thiếu RAM hoặc sai `hadoop.env` |
| Git Bash đổi `/opt/...` thành `C:/Program Files/Git/opt/...` | Chạy `export MSYS_NO_PATHCONV=1` trước lệnh `docker exec` |
| Spark job lỗi ngay khi khởi động: `File does not exist: hdfs://namenode:9000/spark-events` | Chưa có thư mục event log → `docker exec namenode hdfs dfs -mkdir -p /spark-events` (`run_pipeline.sh` tự tạo) |
| `spark-history-server` restart liên tục, log báo `file:/tmp/spark-events does not exist` | Image cũ, chưa có cấu hình event log → `docker compose build spark-master` rồi `up -d` |
| `docker compose build` lỗi `failed to resolve source metadata ... proxy` / pip không tải được package | Proxy của Docker Desktop sai → Settings → Resources → Proxies |
| `hdfs fsck /` báo nhiều `Under-replicated blocks` | File ghi lúc replication cũ (3) hoặc lúc mới có 1 DataNode → `docker exec namenode hdfs dfs -setrep -R 2 /cic-ids2017` |

## Tắt / dọn dẹp

```bash
docker compose -f hdfs/docker-compose.yml down       # tắt container, GIỮ dữ liệu HDFS + Hive metastore
docker compose -f hdfs/docker-compose.yml down -v    # XÓA toàn bộ dữ liệu (phải chạy lại pipeline)
```
