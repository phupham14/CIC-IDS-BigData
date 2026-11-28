"""
Kiểm tra chất lượng dữ liệu sau transform (bước cuối của Spark pipeline).

Input : cic_ids2017.flows (Parquet), flows_csv, dim_attack_category
        hdfs:///cic-ids2017/processed/cleaned_spark/   (để đối chiếu số dòng)
Output: spark/reports/quality_report.json
        exit code 1 nếu có check mức "error" thất bại -> run_pipeline.sh dừng lại

Hai loại check:
  - Rule theo dòng : đếm số dòng vi phạm (tính chung trong 1 lần aggregate)
  - Check toàn bảng: duy nhất, trùng lặp, nhất quán số dòng giữa các tầng/định dạng
"""
import json
import os
import sys
import time
from functools import reduce

from pyspark.sql import functions as F

from cleaning_rules import NON_NEGATIVE
from dimensions import ATTACK_CATEGORIES
from features import pseudo_window
from schema import DOUBLE_COLUMNS, FEATURE_COLUMNS, LABEL_TO_CATEGORY

METADATA_COLUMNS = ["label", "attack_category", "is_attack", "day", "session", "source_file",
                    "seq_index", "time_bucket", "pseudo_minute", "port_range", "service", "service_group"]
COUNT_COLUMNS = ["total_fwd_packets", "total_backward_packets"]


def any_of(conditions):
    return reduce(lambda a, b: a | b, conditions)


def row_rules(df):
    """[(tên, mức độ, mô tả, điều kiện VI PHẠM)] - dòng có giá trị null ở điều kiện không bị tính."""
    features = [c for c in FEATURE_COLUMNS if c in df.columns]
    doubles = [c for c in DOUBLE_COLUMNS if c in df.columns]
    mapping = F.create_map(*[F.lit(x) for kv in LABEL_TO_CATEGORY.items() for x in kv])
    start, length = pseudo_window()
    return [
        ("not_null_required", "error", "Feature gốc + metadata không được null",
         any_of([F.col(c).isNull() for c in features + METADATA_COLUMNS])),
        ("no_nan_infinity", "error", "Không còn NaN / Infinity trong cột số thực",
         any_of([F.isnan(c) | (F.abs(F.col(c)) == float("inf")) for c in doubles])),
        ("non_negative", "error", "Thời gian, tốc độ, số gói tin không âm",
         any_of([F.col(c) < 0 for c in NON_NEGATIVE + COUNT_COLUMNS])),
        ("destination_port_range", "error", "destination_port trong [0, 65535]",
         ~F.col("destination_port").between(0, 65535)),
        ("label_known", "error", "Label thuộc 15 nhãn của CIC-IDS2017",
         ~F.col("label").isin(list(LABEL_TO_CATEGORY))),
        ("category_matches_label", "error", "attack_category đúng theo LABEL_TO_CATEGORY",
         F.col("attack_category") != mapping[F.col("label")]),
        ("is_attack_matches_label", "error", "is_attack = 1 khi và chỉ khi label != BENIGN",
         F.col("is_attack") != (F.col("label") != "BENIGN").cast("int")),
        ("seq_index_non_negative", "error", "seq_index >= 0",
         F.col("seq_index") < 0),
        ("time_bucket_range", "error", "time_bucket trong [0, 99]",
         ~F.col("time_bucket").between(0, 99)),
        ("pseudo_minute_in_window", "error", "pseudo_minute nằm trong khung giờ của file/session",
         (F.col("pseudo_minute") < start) | (F.col("pseudo_minute") >= start + length)),
        ("total_packets_consistent", "error", "total_packets = fwd + bwd",
         F.col("total_packets") != F.col("total_fwd_packets") + F.col("total_backward_packets")),
        ("has_response_consistent", "error", "has_response = 1 khi và chỉ khi có gói tin chiều về",
         F.col("has_response") != (F.col("total_backward_packets") > 0).cast("int")),
        ("fwd_bytes_share_range", "error", "fwd_bytes_share trong [0, 1]",
         ~F.col("fwd_bytes_share").between(0, 1)),
        ("known_service_ratio", "warn", "Dưới 50% flow có port nằm trong dim_port_service",
         F.col("service") == "unknown"),
    ]


def result(name, severity, description, passed, observed):
    return {"check": name, "severity": severity, "passed": bool(passed),
            "observed": observed, "description": description}


def run_checks(flows, silver=None, flows_csv=None, dim_category=None):
    """Chạy toàn bộ check trên bảng flows; silver / flows_csv / dim_category không bắt buộc."""
    results = []
    rules = row_rules(flows)
    agg = flows.agg(F.count(F.lit(1)).alias("rows"),
                    *[F.sum(F.when(cond, 1).otherwise(0)).alias(name) for name, _, _, cond in rules]).first()
    rows = agg["rows"]
    results.append(result("row_count_positive", "error", "Bảng flows có dữ liệu", rows > 0, rows))

    for name, severity, description, _ in rules:
        violations = agg[name] or 0
        # rule "warn" ở đây là tỉ lệ, không phải "phải bằng 0"
        passed = violations <= rows * 0.5 if severity == "warn" else violations == 0
        results.append(result(name, severity, description, passed, violations))

    # --- Check toàn bảng ------------------------------------------------------
    distinct_seq = flows.select("source_file", "seq_index").distinct().count()
    results.append(result("unique_seq_index", "error", "(source_file, seq_index) là duy nhất",
                          distinct_seq == rows, rows - distinct_seq))

    dedup_cols = [c for c in FEATURE_COLUMNS if c in flows.columns] + ["label"]
    distinct_flows = flows.select(dedup_cols).distinct().count()
    results.append(result("no_duplicate_flows", "error", "Không còn flow trùng (feature + label)",
                          distinct_flows == rows, rows - distinct_flows))

    categories = {r[0] for r in flows.select("attack_category").distinct().collect()}
    expected = set(LABEL_TO_CATEGORY.values())
    results.append(result("all_categories_present", "warn", "Đủ 9 nhóm tấn công",
                          categories == expected, sorted(expected - categories)))

    dim = ({r[0] for r in dim_category.select("attack_category").collect()} if dim_category is not None
           else {c for c, _, _ in ATTACK_CATEGORIES})
    results.append(result("category_in_dimension", "error", "Mọi attack_category đều có trong dim_attack_category",
                          categories <= dim, sorted(categories - dim)))

    if silver is not None:
        silver_rows = silver.count()
        results.append(result("rows_match_silver", "error", "flows có đúng số dòng của cleaned_spark (join không làm mất/nhân dòng)",
                              silver_rows == rows, {"flows": rows, "cleaned_spark": silver_rows}))
    if flows_csv is not None:
        csv_rows = flows_csv.count()
        results.append(result("rows_match_csv", "error", "flows_csv có đúng số dòng của flows (Parquet)",
                              csv_rows == rows, {"flows": rows, "flows_csv": csv_rows}))
    return results


if __name__ == "__main__":
    from config import get_spark, HIVE_DB, SPARK_CLEANED_DIR, REPORT_DIR

    spark = get_spark("quality_checks")
    start = time.time()
    flows = spark.table(f"{HIVE_DB}.flows").persist()
    results = run_checks(flows,
                         silver=spark.read.parquet(SPARK_CLEANED_DIR),
                         flows_csv=spark.table(f"{HIVE_DB}.flows_csv"),
                         dim_category=spark.table(f"{HIVE_DB}.dim_attack_category"))

    failed = [r for r in results if not r["passed"]]
    errors = [r for r in failed if r["severity"] == "error"]
    report = {"table": f"{HIVE_DB}.flows",
              "checks_total": len(results),
              "checks_failed": len(failed),
              "errors": len(errors),
              "passed": not errors,
              "elapsed_seconds": round(time.time() - start, 1),
              "checks": results}

    os.makedirs(REPORT_DIR, exist_ok=True)
    with open(os.path.join(REPORT_DIR, "quality_report.json"), "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2, ensure_ascii=False)

    for r in results:
        status = "PASS" if r["passed"] else ("FAIL" if r["severity"] == "error" else "WARN")
        print(f"{status:<4}  {r['check']:<26} {json.dumps(r['observed'], ensure_ascii=False)}")
    print(f"\n{len(results) - len(failed)}/{len(results)} check đạt, {len(errors)} lỗi")
    spark.stop()
    sys.exit(1 if errors else 0)
