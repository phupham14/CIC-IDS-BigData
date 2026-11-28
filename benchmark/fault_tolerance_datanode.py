"""Demo 2 (TC3.3): Kiểm thử chịu lỗi HDFS DataNode (Transparent Failover khi SIGKILL).

Chạy trong container jupyter:
  spark-submit --master spark://spark-master:7077 \
    /opt/project/benchmark/fault_tolerance_datanode.py
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, LongType

spark = (
    SparkSession.builder
    .appName("fault-tolerance-datanode")
    .getOrCreate()
)

print("==> Loading and deep-scanning flows data blocks from HDFS...")
# Sử dụng URL HDFS tường minh tránh hiểu nhầm local fs
df = spark.read.parquet("hdfs://namenode:9000/cic-ids2017/processed/flows")

# Lấy 25 cột số để ép Spark đọc và giải nén toàn bộ các block thực tế (chống Column Pruning)
numeric_cols = [
    f.name for f in df.schema.fields
    if isinstance(f.dataType, (DoubleType, LongType, IntegerType))
][:25]

agg_exprs = [F.count(F.lit(1)).alias("total_count")]
for col_name in numeric_cols:
    agg_exprs.append(F.avg(col_name).alias(f"avg_{col_name}"))
    agg_exprs.append(F.sum(col_name).alias(f"sum_{col_name}"))

# Chạy 3 vòng lặp để duy trì quét dữ liệu trong 12–20 giây, tạo khoảng thời gian đủ để kill DataNode
print("==> Scanning 25 numeric columns across 3 iterations (~15s)... RUN DOCKER KILL DATANODE NOW!")
for iteration in range(1, 4):
    print(f"--- Scan iteration {iteration}/3 ---")
    res = df.groupBy("destination_port").agg(*agg_exprs)
    res.write.format("noop").mode("overwrite").save()

total_rows = df.count()
print(f"==> COMPLETED SUCCESSFULLY: Read all {total_rows} rows!")
spark.stop()
