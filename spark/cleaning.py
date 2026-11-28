"""
Giai đoạn 2 - Data Cleaning bằng PySpark.

Input : hdfs:///cic-ids2017/raw/<day>/*.csv          (CSV gốc, 79 cột)
Output: hdfs:///cic-ids2017/processed/cleaned_spark/  (Parquet, partition theo day)
        spark/reports/cleaning_report.json           (số dòng qua từng bước)
"""
import json
import os
import time

from pyspark.sql import functions as F

from cleaning_rules import (header_mismatches, add_source_metadata, add_seq_index, normalize_labels,
                            drop_null_inf, drop_negative, drop_duplicate_flows)
from config import get_spark, RAW_DIR, SPARK_CLEANED_DIR, REPORT_DIR
from schema import RAW_SCHEMA

spark = get_spark("cleaning")
# Mỗi file CSV nằm trọn trong 1 split -> giữ đúng thứ tự dòng khi đánh seq_index
spark.conf.set("spark.sql.files.maxPartitionBytes", str(1024 * 1024 * 1024))

report = {"steps": []}
start = time.time()


def log_step(name, df):
    count = df.count()
    prev = report["steps"][-1]["rows"] if report["steps"] else count
    report["steps"].append({"step": name, "rows": count, "removed": prev - count})
    print(f"[{name}] rows = {count:,} (removed {prev - count:,})")


# ---------------------------------------------------------------------------
# 1. Kiểm tra header của từng file khớp với schema tường minh
# ---------------------------------------------------------------------------
files = [r.path for r in spark.read.format("binaryFile")
         .option("recursiveFileLookup", True).load(RAW_DIR).select("path").collect()
         if r.path.endswith(".csv")]

for path in files:
    diff = header_mismatches(spark.read.text(path).first()[0])
    if diff:
        raise ValueError(f"Header không khớp schema: {path}\n{diff[:5]}")
print(f"Header OK cho {len(files)} file")

# ---------------------------------------------------------------------------
# 2. Đọc CSV với schema tường minh + metadata nguồn (day, session)
# ---------------------------------------------------------------------------
df = (spark.read
      .option("header", True)
      .option("enforceSchema", True)
      .option("mode", "PERMISSIVE")
      .option("ignoreLeadingWhiteSpace", True)
      .option("positiveInf", "Infinity")
      .option("negativeInf", "-Infinity")
      .option("recursiveFileLookup", True)
      .schema(RAW_SCHEMA)
      .csv(RAW_DIR))
df = add_source_metadata(df)

# ---------------------------------------------------------------------------
# 3. seq_index: vị trí dòng trong file gốc (dùng làm thời gian tương đối)
#    Phải đánh TRƯỚC khi lọc dòng để giữ đúng vị trí ban đầu.
# ---------------------------------------------------------------------------
df = add_seq_index(df).persist()
log_step("raw", df)

# ---------------------------------------------------------------------------
# 4. Chuẩn hóa label + map nhóm tấn công
# ---------------------------------------------------------------------------
df = normalize_labels(df)

# ---------------------------------------------------------------------------
# 5. Infinity / NaN -> null, sau đó loại dòng thiếu giá trị
# ---------------------------------------------------------------------------
df = drop_null_inf(df)
log_step("drop_null_inf", df)

# ---------------------------------------------------------------------------
# 6. Loại giá trị âm vô lý (flow_duration, flow_bytes_s, flow_packets_s)
# ---------------------------------------------------------------------------
df = drop_negative(df)
log_step("drop_negative", df)

# ---------------------------------------------------------------------------
# 7. Loại duplicate (chỉ xét feature + label, bỏ qua metadata nguồn)
# ---------------------------------------------------------------------------
df = drop_duplicate_flows(df).persist()
log_step("drop_duplicates", df)

# ---------------------------------------------------------------------------
# 8. Ghi Parquet, partition theo day
# ---------------------------------------------------------------------------
(df.repartition("day")
   .write.mode("overwrite")
   .partitionBy("day")
   .parquet(SPARK_CLEANED_DIR))
print(f"Đã ghi: {SPARK_CLEANED_DIR}")

# ---------------------------------------------------------------------------
# 9. Report
# ---------------------------------------------------------------------------
report["label_counts"] = {r["label"]: r["count"] for r in
                          df.groupBy("label").count().orderBy(F.desc("count")).collect()}
report["category_counts"] = {r["attack_category"]: r["count"] for r in
                             df.groupBy("attack_category").count().orderBy(F.desc("count")).collect()}
report["unknown_labels"] = [r["label"] for r in
                            df.filter(F.col("attack_category") == "unknown")
                            .select("label").distinct().collect()]
report["elapsed_seconds"] = round(time.time() - start, 1)

os.makedirs(REPORT_DIR, exist_ok=True)
with open(os.path.join(REPORT_DIR, "cleaning_report.json"), "w", encoding="utf-8") as f:
    json.dump(report, f, indent=2, ensure_ascii=False)

print(json.dumps(report, indent=2, ensure_ascii=False))
spark.stop()
