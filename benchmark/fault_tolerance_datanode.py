"""B6 - Job dùng cho kịch bản kill HDFS DataNode (do fault_tolerance.py điều khiển, chạy trong jupyter).

Quét toàn bộ block của bảng flows (25 cột số, lặp 3 lần, không cache) -> HDFS client phải đọc
mọi block. Khi một DataNode bị kill: block có bản sao thứ 2 (dfs.replication = 2) trên DataNode
còn lại -> client tự chuyển sang bản sao đó, job không lỗi và kết quả không đổi.

In ra 1 dòng "RESULT {json}": seconds, rows (số dòng đọc được), checksum (tổng các cột nguyên).
"""
import json
import time

from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, DoubleType

from config import get_spark, FLOWS_PARQUET_DIR

spark = get_spark("fault-tolerance-datanode")

start = time.perf_counter()
df = spark.read.parquet(FLOWS_PARQUET_DIR)
numeric = [f.name for f in df.schema.fields if isinstance(f.dataType, (DoubleType, LongType, IntegerType))][:25]
integral = [f.name for f in df.schema.fields
            if f.name in numeric and isinstance(f.dataType, (LongType, IntegerType))]

rows, checksum = None, 0
for iteration in range(1, 4):
    # Đọc + giải nén 25 cột (tránh column pruning), checksum chỉ cộng cột nguyên -> so sánh chính xác
    r = df.agg(F.count(F.lit(1)).alias("rows"),
               *[F.sum(c).alias(f"sum_{c}") for c in integral],
               *[F.avg(c).alias(f"avg_{c}") for c in numeric if c not in integral]).first()
    rows = r["rows"]
    checksum += sum(r[f"sum_{c}"] for c in integral)
    print(f"iteration {iteration}/3: rows={rows:,}", flush=True)

print("RESULT " + json.dumps({"seconds": round(time.perf_counter() - start, 3),
                              "rows": rows, "checksum": checksum}), flush=True)
spark.stop()
