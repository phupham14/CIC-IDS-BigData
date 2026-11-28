"""
Feature engineering dạng hàm (DataFrame -> DataFrame), dùng chung cho transform.py,
quality_checks.py và tests/.
"""
from pyspark.sql import functions as F

from dimensions import SESSION_WINDOWS, FILE_WINDOWS


def constant_columns(df, columns):
    """Các cột chỉ có một giá trị trên toàn dataset (không mang thông tin)."""
    stats = df.agg(*[F.min(c).alias(f"min__{c}") for c in columns],
                   *[F.max(c).alias(f"max__{c}") for c in columns]).first()
    return [c for c in columns if stats[f"min__{c}"] == stats[f"max__{c}"]]


# ---------------------------------------------------------------------------
# Thời gian giả lập từ seq_index (xem dimensions.SESSION_WINDOWS)
# ---------------------------------------------------------------------------
def window_lookup(windows, key_col, fn):
    return F.create_map(*[F.lit(x) for k, w in windows.items() for x in (k, fn(*w))])[F.col(key_col)]


def pseudo_window():
    """(phút bắt đầu, độ dài khung giờ) - ưu tiên FILE_WINDOWS, nếu không có thì theo session."""
    start = F.coalesce(window_lookup(FILE_WINDOWS, "source_file", lambda s, e: s),
                       window_lookup(SESSION_WINDOWS, "session", lambda s, e: s))
    length = F.coalesce(window_lookup(FILE_WINDOWS, "source_file", lambda s, e: e - s),
                        window_lookup(SESSION_WINDOWS, "session", lambda s, e: e - s))
    return start, length


def add_pseudo_time(df):
    """time_bucket (0..99), pseudo_minute/hour/time. Cần seq_index, file_rows, source_file, session."""
    position = F.col("seq_index") / F.col("file_rows")          # 0.0 -> 1.0 trong file
    start, length = pseudo_window()
    return (df
            .withColumn("time_bucket", F.floor(position * 100).cast("int"))
            .withColumn("pseudo_minute", F.floor(start + position * length).cast("int"))
            .withColumn("pseudo_hour", F.floor(F.col("pseudo_minute") / 60).cast("int"))
            .withColumn("pseudo_time", F.format_string("%02d:%02d",
                                                       F.col("pseudo_hour"), F.col("pseudo_minute") % 60)))


# ---------------------------------------------------------------------------
# Feature mạng: dải port + service (JOIN với bảng dimension)
# ---------------------------------------------------------------------------
def add_port_features(df, dim_port):
    df = (df
          .withColumn("destination_port", F.col("destination_port").cast("int"))
          .withColumn("port_range",
                      F.when(F.col("destination_port") <= 1023, "well_known")
                       .when(F.col("destination_port") <= 49151, "registered")
                       .otherwise("dynamic")))
    return (df.join(F.broadcast(dim_port), on="destination_port", how="left")
              .withColumn("service", F.coalesce("service", F.lit("unknown")))
              .withColumn("service_group", F.coalesce("service_group", F.lit("unknown"))))


# ---------------------------------------------------------------------------
# Feature lưu lượng
# ---------------------------------------------------------------------------
def add_traffic_features(df):
    total_packets = F.col("total_fwd_packets") + F.col("total_backward_packets")
    total_bytes = F.col("total_length_of_fwd_packets") + F.col("total_length_of_bwd_packets")
    return (df
            .withColumn("flow_duration_s", F.col("flow_duration") / 1e6)          # micro giây -> giây
            .withColumn("total_packets", total_packets)
            .withColumn("total_bytes", total_bytes)
            .withColumn("bytes_per_packet",
                        F.when(total_packets > 0, total_bytes / total_packets))
            .withColumn("fwd_bwd_packet_ratio",
                        F.when(F.col("total_backward_packets") > 0,
                               F.col("total_fwd_packets") / F.col("total_backward_packets")))
            .withColumn("fwd_bytes_share",
                        F.when(total_bytes > 0, F.col("total_length_of_fwd_packets") / total_bytes))
            .withColumn("has_response", (F.col("total_backward_packets") > 0).cast("int")))
