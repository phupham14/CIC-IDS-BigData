"""Demo 1 (TC3.2): Kiểm thử chịu lỗi Spark Worker (Stage Resubmission khi SIGKILL).

Chạy trong container jupyter:
  spark-submit --master spark://spark-master:7077 \
    --conf spark.network.timeout=30s \
    --conf spark.executor.heartbeatInterval=5s \
    /opt/project/benchmark/fault_tolerance_worker.py
"""
import time

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

spark = (
    SparkSession.builder
    .appName("fault-tolerance-worker")
    .config("spark.sql.shuffle.partitions", "32")
    .getOrCreate()
)

t0 = time.perf_counter()
print("==> Loading flows table from HDFS for heavy Shuffle workload...")
df = spark.read.parquet("hdfs://namenode:9000/cic-ids2017/processed/flows")

# Ép nhiều stage Shuffle (repartition + groupBy + window) để giữ tác vụ chạy đủ lâu
print("==> Executing Shuffle Stages... RUN 'docker update --restart=no spark-worker-2 && docker kill -s SIGKILL spark-worker-2' NOW!")
for iteration in range(1, 4):
    print(f"--- Shuffle iteration {iteration}/3 ---")
    agg_df = (
        df.repartition(32, "destination_port", "attack_category")
        .groupBy("destination_port", "attack_category", "label")
        .agg(
            F.count("*").alias("flow_cnt"),
            F.avg("flow_duration").alias("avg_duration"),
            F.sum("total_bytes").alias("sum_bytes"),
            F.sum("total_packets").alias("sum_packets"),
        )
    )
    w = Window.partitionBy("attack_category").orderBy(F.desc("flow_cnt"))
    ranked = agg_df.withColumn("rn", F.row_number().over(w)).filter(F.col("rn") <= 10)
    ranked.write.format("noop").mode("overwrite").save()

elapsed = round(time.perf_counter() - t0, 2)
print(f"==> COMPLETED SUCCESSFULLY (SUCCESS) in {elapsed}s!")
spark.stop()
