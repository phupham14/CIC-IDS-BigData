"""B6 - Job dùng cho kịch bản kill Spark worker (do fault_tolerance.py điều khiển, chạy trong jupyter).

Job nhiều stage shuffle (repartition + groupBy + window, lặp 3 lần) để giữ executor bận đủ lâu.
Khi một worker bị kill: executor + shuffle output trên worker đó mất -> Spark chạy lại task /
stage bị ảnh hưởng trên worker còn lại. Kết quả phải giống hệt lần chạy không lỗi.

In ra 1 dòng "RESULT {json}": seconds, rows (tổng số flow), checksum (tổng các giá trị nguyên).
"""
import json
import time

from pyspark.sql import Window, functions as F

from config import get_spark, FLOWS_PARQUET_DIR

spark = get_spark("fault-tolerance-worker")
spark.conf.set("spark.sql.shuffle.partitions", "32")

start = time.perf_counter()
df = spark.read.parquet(FLOWS_PARQUET_DIR)
rows, checksum = None, 0
for iteration in range(1, 4):
    agg = (df.repartition(32, "destination_port", "attack_category")
             .groupBy("destination_port", "attack_category", "label")
             .agg(F.count("*").alias("flow_cnt"),
                  F.sum("total_packets").alias("sum_packets")))
    w = Window.partitionBy("attack_category").orderBy(F.desc("flow_cnt"), "destination_port", "label")
    top = agg.withColumn("rn", F.row_number().over(w)).filter(F.col("rn") <= 10)
    total = agg.agg(F.sum("flow_cnt").alias("flows"), F.sum("sum_packets").alias("packets")).first()
    top_flows = top.agg(F.sum("flow_cnt")).first()[0]
    rows = total["flows"]
    checksum += total["packets"] + top_flows
    print(f"iteration {iteration}/3: flows={rows:,}", flush=True)

print("RESULT " + json.dumps({"seconds": round(time.perf_counter() - start, 3),
                              "rows": rows, "checksum": checksum}), flush=True)
spark.stop()
