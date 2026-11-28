"""quality_checks.py: dữ liệu sạch phải qua hết, mỗi loại lỗi phải bị đúng check bắt được."""
import pytest
from pyspark.sql import functions as F

from quality_checks import run_checks

LABELS = ["BENIGN", "BENIGN", "DoS Hulk", "PortScan", "Web Attack � XSS"]


def failed_errors(results):
    return {r["check"] for r in results if not r["passed"] and r["severity"] == "error"}


@pytest.fixture
def flows(make_flows):
    return make_flows([{"label": label} for label in LABELS])


def test_clean_flows_pass_all_error_checks(flows):
    results = run_checks(flows, silver=flows, flows_csv=flows)
    assert failed_errors(results) == set()
    # Dữ liệu giả chỉ có 4/9 nhóm -> chỉ cảnh báo, không chặn pipeline
    warn = {r["check"]: r for r in results if r["severity"] == "warn"}
    assert not warn["all_categories_present"]["passed"]
    assert warn["known_service_ratio"]["passed"]


@pytest.mark.parametrize("column, value, expected", [
    ("flow_duration", -1, "non_negative"),
    ("flow_bytes_s", float("inf"), "no_nan_infinity"),
    ("destination_port", 70000, "destination_port_range"),
    ("destination_port", None, "not_null_required"),
    ("label", "Unknown Attack", "label_known"),
    ("attack_category", "ddos", "category_matches_label"),
    ("is_attack", 1, "is_attack_matches_label"),
    ("time_bucket", 100, "time_bucket_range"),
    ("pseudo_minute", 23 * 60, "pseudo_minute_in_window"),
    ("total_packets", 0, "total_packets_consistent"),
    ("has_response", 0, "has_response_consistent"),
    ("fwd_bytes_share", 1.5, "fwd_bytes_share_range"),
])
def test_row_rule_detects_violation(flows, column, value, expected):
    # Làm hỏng đúng 1 dòng BENIGN đầu tiên (seq_index = 0), giữ nguyên kiểu cột
    bad = F.lit(value).cast(flows.schema[column].dataType)
    broken = flows.withColumn(column, F.when(F.col("seq_index") == 0, bad).otherwise(F.col(column)))
    results = {r["check"]: r for r in run_checks(broken)}
    assert expected in failed_errors(results.values())
    assert results[expected]["observed"] == 1


def test_detects_duplicate_rows(flows):
    results = run_checks(flows.union(flows.filter(F.col("seq_index") == 0)))
    assert {"unique_seq_index", "no_duplicate_flows"} <= failed_errors(results)


def test_detects_category_missing_from_dimension(spark, flows):
    dim = spark.createDataFrame([("normal",), ("dos",)], ["attack_category"])
    results = {r["check"]: r for r in run_checks(flows, dim_category=dim)}
    assert not results["category_in_dimension"]["passed"]
    assert results["category_in_dimension"]["observed"] == ["portscan", "web_attack"]


def test_detects_row_count_mismatch_between_layers(flows):
    results = run_checks(flows, silver=flows.limit(3), flows_csv=flows.union(flows))
    assert {"rows_match_silver", "rows_match_csv"} <= failed_errors(results)


def test_empty_table_fails(flows):
    assert "row_count_positive" in failed_errors(run_checks(flows.limit(0)))
