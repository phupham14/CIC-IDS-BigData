"""Các bước làm sạch trong cleaning_rules.py (Spark local)."""
import pytest
from pyspark.sql import functions as F

from cleaning_rules import (add_source_metadata, add_seq_index, normalize_labels,
                            drop_null_inf, drop_negative, drop_duplicate_flows)


@pytest.mark.parametrize("path, day, session", [
    ("hdfs://namenode:9000/cic-ids2017/raw/monday/Monday-WorkingHours.pcap_ISCX.csv",
     "monday", "fullday"),
    ("hdfs://namenode:9000/cic-ids2017/raw/thursday/Thursday-WorkingHours-Morning-WebAttacks.pcap_ISCX.csv",
     "thursday", "morning"),
    ("hdfs://namenode:9000/cic-ids2017/raw/friday/Friday-WorkingHours-Afternoon-DDos.pcap_ISCX.csv",
     "friday", "afternoon"),
])
def test_source_metadata(spark, path, day, session):
    row = add_source_metadata(spark.range(1), path=F.lit(path)).first()
    assert row["source_file"] == path.rsplit("/", 1)[1][:-len(".csv")]
    assert (row["day"], row["session"]) == (day, session)


def test_seq_index_follows_row_order_per_file(spark):
    rows = [("a", i) for i in range(5)] + [("b", i) for i in range(3)]
    df = add_seq_index(spark.createDataFrame(rows, ["source_file", "position"]).coalesce(1))
    result = df.collect()
    assert all(r["seq_index"] == r["position"] for r in result)
    assert {r["source_file"]: r["file_rows"] for r in result} == {"a": 5, "b": 3}


@pytest.mark.parametrize("raw, label, category, is_attack", [
    ("Web Attack � Brute Force", "Web Attack-Brute Force", "web_attack", 1),
    ("Web Attack \x96 XSS", "Web Attack-XSS", "web_attack", 1),
    ("Web Attack – Sql Injection", "Web Attack-Sql Injection", "web_attack", 1),
    ("FTP-Patator", "FTP-Patator", "brute_force", 1),
    ("DoS Hulk", "DoS Hulk", "dos", 1),
    (" BENIGN ", "BENIGN", "normal", 0),
    ("Something New", "Something New", "unknown", 1),
])
def test_normalize_labels(make_raw, raw, label, category, is_attack):
    row = normalize_labels(make_raw([{"label": raw}])).first()
    assert (row["label"], row["attack_category"], row["is_attack"]) == (label, category, is_attack)


def test_drop_null_inf(make_raw):
    df = make_raw([
        {},                                       # giữ
        {"flow_bytes_s": float("inf")},
        {"flow_packets_s": float("-inf")},
        {"flow_iat_mean": float("nan")},
        {"total_fwd_packets": None},
        {"label": None},
    ])
    assert drop_null_inf(df).count() == 1


def test_drop_negative_keeps_init_win_sentinel(make_raw):
    df = make_raw([
        {"init_win_bytes_forward": -1, "init_win_bytes_backward": -1},   # giữ: sentinel của CICFlowMeter
        {"flow_duration": -1},
        {"flow_bytes_s": -0.5},
        {"flow_packets_s": -2.0},
    ])
    result = drop_negative(df).collect()
    assert len(result) == 1
    assert result[0]["init_win_bytes_forward"] == -1


def test_drop_duplicates_ignores_source_metadata(make_raw):
    same = {"flow_duration": 7}
    df = (make_raw([same, same, {**same, "label": "DDoS"}])
          .withColumn("source_file", F.monotonically_increasing_id().cast("string")))
    result = drop_duplicate_flows(df)
    assert result.count() == 2                    # trùng feature + label dù khác file -> 1 dòng
    assert "fwd_header_length_1" not in result.columns
