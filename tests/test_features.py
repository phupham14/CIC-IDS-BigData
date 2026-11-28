"""Feature engineering trong features.py (Spark local)."""
import pytest

from dimensions import port_service_df
from features import constant_columns, add_pseudo_time, add_port_features, add_traffic_features

MONDAY = "Monday-WorkingHours.pcap_ISCX"
DDOS = "Friday-WorkingHours-Afternoon-DDos.pcap_ISCX"


@pytest.mark.parametrize("source_file, session, seq_index, bucket, minute, time", [
    (MONDAY, "fullday", 0, 0, 9 * 60, "09:00"),
    (MONDAY, "fullday", 50, 50, 13 * 60, "13:00"),
    (MONDAY, "fullday", 99, 99, 16 * 60 + 55, "16:55"),
    # File DDoS dùng FILE_WINDOWS (15h-17h) thay vì khung afternoon (13h-17h)
    (DDOS, "afternoon", 0, 0, 15 * 60, "15:00"),
])
def test_pseudo_time(spark, source_file, session, seq_index, bucket, minute, time):
    df = spark.createDataFrame([(source_file, session, seq_index, 100)],
                               ["source_file", "session", "seq_index", "file_rows"])
    row = add_pseudo_time(df).first()
    assert (row["time_bucket"], row["pseudo_minute"], row["pseudo_time"]) == (bucket, minute, time)
    assert row["pseudo_hour"] == minute // 60


@pytest.mark.parametrize("port, port_range, service, group", [
    (80, "well_known", "http", "web"),
    (1023, "well_known", "unknown", "unknown"),
    (1024, "registered", "unknown", "unknown"),
    (3389, "registered", "rdp", "remote_access"),
    (49151, "registered", "unknown", "unknown"),
    (49152, "dynamic", "unknown", "unknown"),
])
def test_port_features(spark, port, port_range, service, group):
    df = spark.createDataFrame([(port,)], "destination_port long")
    row = add_port_features(df, port_service_df(spark)).first()
    assert (row["port_range"], row["service"], row["service_group"]) == (port_range, service, group)


def test_port_join_keeps_row_count(spark):
    df = spark.createDataFrame([(80,), (80,), (12345,)], "destination_port long")
    assert add_port_features(df, port_service_df(spark)).count() == 3


def test_traffic_features(spark):
    cols = ["flow_duration", "total_fwd_packets", "total_backward_packets",
            "total_length_of_fwd_packets", "total_length_of_bwd_packets"]
    df = spark.createDataFrame([
        (2_000_000, 3, 1, 300.0, 100.0),     # flow bình thường
        (10, 2, 0, 0.0, 0.0),                # không có phản hồi, 0 byte
    ], cols)
    normal, no_response = add_traffic_features(df).orderBy("flow_duration", ascending=False).collect()

    assert normal["flow_duration_s"] == 2.0
    assert (normal["total_packets"], normal["total_bytes"]) == (4, 400.0)
    assert normal["bytes_per_packet"] == 100.0
    assert normal["fwd_bwd_packet_ratio"] == 3.0
    assert normal["fwd_bytes_share"] == 0.75
    assert normal["has_response"] == 1

    assert no_response["fwd_bwd_packet_ratio"] is None     # không chia cho 0
    assert no_response["fwd_bytes_share"] is None
    assert no_response["bytes_per_packet"] == 0.0
    assert no_response["has_response"] == 0


def test_constant_columns(spark):
    df = spark.createDataFrame([(1, 5, 0.0), (2, 5, 0.0), (3, 5, 0.0)], ["a", "b", "c"])
    assert constant_columns(df, ["a", "b", "c"]) == ["b", "c"]
