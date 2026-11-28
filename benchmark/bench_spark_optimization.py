"""B5 - Thí nghiệm tối ưu hóa Spark Benchmark chuẩn hóa (noop sink, AQE, Join, Caching).

Chạy trong container jupyter:
  python3 /opt/project/benchmark/bench_spark_optimization.py
  spark-submit /opt/project/benchmark/bench_spark_optimization.py --runs 3
"""
import argparse
import os
import time

from pyspark.sql import functions as F

from common import RESULTS_DIR, now, row, save
from config import get_spark

PLANS_PATH = os.path.join(RESULTS_DIR, "b5_physical_plans.txt")

CACHE_COLS = [
    "destination_port",
    "attack_category",
    "label",
    "flow_duration",
    "total_bytes",
    "total_packets",
    "flow_bytes_s",
    "bytes_per_packet",
    "syn_flag_count",
    "ack_flag_count",
    "fin_flag_count",
    "psh_flag_count",
]


def measure_noop(df):
    """Thực thi toàn bộ DAG bằng noop sink và trả về thời gian (giây)."""
    t0 = time.perf_counter()
    df.write.format("noop").mode("overwrite").save()
    return round(time.perf_counter() - t0, 3)


def append_physical_plan(config_name, df):
    """Ép cập nhật queryExecution trên tập kết quả nhỏ và lưu Final Physical Plan."""
    df._jdf.collect()
    final_plan = df._jdf.queryExecution().executedPlan().toString()
    os.makedirs(RESULTS_DIR, exist_ok=True)
    with open(PLANS_PATH, "a", encoding="utf-8") as f:
        f.write(f"\n=== Plan: {config_name} ===\n{final_plan}\n")


def run_aqe_matrix(spark, runs):
    """Nhóm 1: Ma trận AQE (False/True) x spark.sql.shuffle.partitions (4, 16, 64, 200)."""
    print("\n==> [B5 - Nhóm 1] Ma trận AQE x Shuffle Partitions")
    sql = """
        SELECT destination_port, attack_category,
               COUNT(*) AS flow_count,
               AVG(flow_duration) AS avg_duration,
               AVG(total_bytes) AS avg_bytes,
               SUM(total_packets) AS sum_packets
        FROM cic_ids2017.flows
        GROUP BY destination_port, attack_category
    """
    results = []
    for aqe in [False, True]:
        spark.conf.set("spark.sql.adaptive.enabled", str(aqe).lower())
        for parts in [4, 16, 64, 200]:
            spark.conf.set("spark.sql.shuffle.partitions", str(parts))
            cfg = f"aqe={aqe}_part={parts}"
            df = spark.sql(sql)
            for run in range(0, runs + 1):  # run 0 = warm-up
                started = now()
                try:
                    sec, status = measure_noop(df), "ok"
                except Exception as e:
                    sec, status = 0.0, f"error: {str(e).splitlines()[0][:100]}"
                results.append(row(
                    benchmark="b5_aqe", engine="spark_sql", task="groupby_flows",
                    table="flows", data_pct=100, config=cfg, run=run,
                    seconds=sec, status=status, started_at=started,
                ))
                print(f"  {cfg:<22} run {run}: {sec}s ({status})")
            append_physical_plan(cfg, df)
    return results


def run_join_experiment(spark, runs):
    """Nhóm 2: So sánh Broadcast Hash Join (BHJ) vs Sort-Merge Join (SMJ)."""
    print("\n==> [B5 - Nhóm 2] Join Strategy: BHJ vs SMJ")
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.shuffle.partitions", "16")

    sql = """
        SELECT d.service_group, f.attack_category,
               COUNT(*) AS flow_count,
               AVG(f.flow_bytes_s) AS avg_flow_bytes_s,
               SUM(f.total_packets) AS sum_packets
        FROM cic_ids2017.flows f
        JOIN cic_ids2017.dim_port_service d
          ON f.destination_port = d.destination_port
        GROUP BY d.service_group, f.attack_category
    """
    configs = [
        ("BHJ", 10 * 1024 * 1024, 10 * 1024 * 1024),
        ("SMJ", -1, -1),
    ]
    results = []
    for cfg_name, static_thresh, adaptive_thresh in configs:
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(static_thresh))
        spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", str(adaptive_thresh))
        df = spark.sql(sql)
        for run in range(0, runs + 1):
            started = now()
            try:
                sec, status = measure_noop(df), "ok"
            except Exception as e:
                sec, status = 0.0, f"error: {str(e).splitlines()[0][:100]}"
            results.append(row(
                benchmark="b5_join", engine="spark_sql", task="join_dim_port",
                table="flows", data_pct=100, config=cfg_name, run=run,
                seconds=sec, status=status, started_at=started,
            ))
            print(f"  join={cfg_name:<6} run {run}: {sec}s ({status})")
        append_physical_plan(f"join_{cfg_name}", df)

    # Khôi phục ngưỡng broadcast mặc định
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
    spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
    return results


def _build_cache_queries(df_sub):
    return [
        ("q1_by_category", df_sub.groupBy("attack_category").agg(
            F.count("*").alias("cnt"), F.avg("flow_duration"), F.sum("total_bytes"))),
        ("q2_by_port", df_sub.groupBy("destination_port").agg(
            F.count("*").alias("cnt"), F.avg("bytes_per_packet"), F.sum("total_packets"))),
        ("q3_by_label", df_sub.groupBy("label").agg(
            F.count("*").alias("cnt"), F.avg("flow_bytes_s"), F.max("flow_duration"))),
        ("q4_tcp_flags", df_sub.groupBy("attack_category").agg(
            F.sum("syn_flag_count"), F.sum("ack_flag_count"),
            F.sum("fin_flag_count"), F.sum("psh_flag_count"))),
        ("q5_high_traffic", df_sub.filter(F.col("total_bytes") > 10000)
            .groupBy("attack_category", "destination_port")
            .agg(F.count("*").alias("cnt"), F.avg("flow_duration"))),
    ]


def run_caching_experiment(spark, runs):
    """Nhóm 3: Multi-Query Caching trên 12 cột (Cold Q1 vs Warm Q2-Q5 vs Uncached)."""
    print("\n==> [B5 - Nhóm 3] Multi-Query Caching (12 cột, 5 truy vấn)")
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.shuffle.partitions", "16")

    results = []
    for mode in ["uncached", "cached"]:
        for run in range(0, runs + 1):
            spark.catalog.clearCache()
            df_sub = spark.table("cic_ids2017.flows").select(*CACHE_COLS)
            if mode == "cached":
                df_sub = df_sub.cache()

            queries = _build_cache_queries(df_sub)
            q_times = []
            for q_name, q_df in queries:
                started = now()
                try:
                    sec, status = measure_noop(q_df), "ok"
                except Exception as e:
                    sec, status = 0.0, f"error: {str(e).splitlines()[0][:100]}"
                q_times.append(sec)
                results.append(row(
                    benchmark="b5_cache", engine="spark_sql", task=q_name,
                    table="flows", data_pct=100, config=mode, run=run,
                    seconds=sec, status=status, started_at=started,
                ))
                print(f"  {mode:<9} {q_name:<16} run {run}: {sec}s ({status})")

            cold_s = round(q_times[0], 3)
            warm_avg_s = round(sum(q_times[1:]) / len(q_times[1:]), 3)
            results.append(row(
                benchmark="b5_cache_summary", engine="spark_sql", task="cold_q1",
                table="flows", data_pct=100, config=mode, run=run,
                seconds=cold_s, status="ok", started_at=now(),
            ))
            results.append(row(
                benchmark="b5_cache_summary", engine="spark_sql", task="warm_avg_q2_5",
                table="flows", data_pct=100, config=mode, run=run,
                seconds=warm_avg_s, status="ok", started_at=now(),
            ))
            print(f"  --> {mode:<9} run {run}: Cold(Q1)={cold_s}s | WarmAvg(Q2-5)={warm_avg_s}s")

            if mode == "cached":
                df_sub.unpersist(blocking=True)
            spark.catalog.clearCache()
    return results


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", type=int, default=3)
    args = parser.parse_args()

    os.makedirs(RESULTS_DIR, exist_ok=True)
    if os.path.exists(PLANS_PATH):
        os.remove(PLANS_PATH)

    spark = get_spark("benchmark-b5-spark-optimization")
    spark.sparkContext.setLogLevel("ERROR")

    all_rows = []
    all_rows.extend(run_aqe_matrix(spark, args.runs))
    all_rows.extend(run_join_experiment(spark, args.runs))
    all_rows.extend(run_caching_experiment(spark, args.runs))

    save("b5_results", all_rows)
    print(f"Saved physical plans -> {PLANS_PATH}")
    spark.stop()


if __name__ == "__main__":
    main()
