"""
Các bước làm sạch dạng hàm (DataFrame -> DataFrame), dùng chung cho cleaning.py và tests/.
"""
from pyspark.sql import Window, functions as F

from schema import COLUMNS, FEATURE_COLUMNS, DOUBLE_COLUMNS, LABEL_TO_CATEGORY, normalize_header

EXPECTED_HEADER = [name for name, _ in COLUMNS]
NON_NEGATIVE = ["flow_duration", "flow_bytes_s", "flow_packets_s"]


def header_mismatches(header_line):
    """So header CSV gốc với schema -> [(vị trí, tên trong file, tên mong đợi)], rỗng nếu khớp."""
    names = [normalize_header(h) for h in header_line.split(",")]
    # Cột "Fwd Header Length" xuất hiện 2 lần trong file gốc
    dup = [i for i, n in enumerate(names) if n == "fwd_header_length"]
    if len(dup) == 2:
        names[dup[1]] = "fwd_header_length_1"
    diff = [(i, a, b) for i, (a, b) in enumerate(zip(names, EXPECTED_HEADER)) if a != b]
    if len(names) != len(EXPECTED_HEADER):
        diff.append((None, f"{len(names)} cột", f"{len(EXPECTED_HEADER)} cột"))
    return diff


def add_source_metadata(df, path=None):
    """source_file, day, session lấy từ đường dẫn file (mặc định: file đang đọc)."""
    path = F.input_file_name() if path is None else path
    return (df
            .withColumn("source_file", F.regexp_extract(path, r"([^/]+)\.csv$", 1))
            .withColumn("day", F.regexp_extract(path, r"/raw/([a-z]+)/", 1))
            .withColumn("session", F.lower(F.regexp_extract("source_file", r"(?i)(morning|afternoon)", 1)))
            .withColumn("session", F.when(F.col("session") == "", "fullday").otherwise(F.col("session"))))


def add_seq_index(df):
    """seq_index = vị trí dòng trong file gốc (0..n-1), file_rows = số dòng của file.
    Phải gọi TRƯỚC khi lọc dòng, và mỗi file phải nằm trong 1 split để giữ đúng thứ tự."""
    return (df
            .withColumn("_mid", F.monotonically_increasing_id())
            .withColumn("seq_index",
                        F.row_number().over(Window.partitionBy("source_file").orderBy("_mid")) - 1)
            .withColumn("file_rows", F.count(F.lit(1)).over(Window.partitionBy("source_file")))
            .drop("_mid"))


def normalize_labels(df):
    """Sửa ký tự rác trong label (vd 'Web Attack � Brute Force') + map nhóm tấn công."""
    # 'DoS Hulk'... không có dấu '-' nên không bị ảnh hưởng; 'FTP-Patator' giữ nguyên
    df = df.withColumn("label", F.trim(F.regexp_replace(
        F.regexp_replace("label", r"[^\x00-\x7F]+", "-"), r"\s*-\s*", "-")))
    mapping = F.create_map(*[F.lit(x) for kv in LABEL_TO_CATEGORY.items() for x in kv])
    return (df
            .withColumn("attack_category", F.coalesce(mapping[F.col("label")], F.lit("unknown")))
            .withColumn("is_attack", (F.col("label") != "BENIGN").cast("int")))


def drop_null_inf(df):
    """Infinity / NaN -> null, sau đó loại dòng thiếu giá trị."""
    for c in DOUBLE_COLUMNS:
        df = df.withColumn(c, F.when(F.isnan(c) | (F.abs(F.col(c)) == float("inf")), None)
                           .otherwise(F.col(c)))
    return df.dropna(subset=FEATURE_COLUMNS + ["label"])


def drop_negative(df):
    """Loại giá trị âm vô lý (thời gian/tốc độ không thể âm).
    Giữ init_win_bytes_* = -1 vì đó là giá trị sentinel của CICFlowMeter."""
    for c in NON_NEGATIVE:
        df = df.filter(F.col(c) >= 0)
    return df


def drop_duplicate_flows(df):
    """Loại duplicate (chỉ xét feature + label, bỏ qua metadata nguồn), bỏ cột trùng fwd_header_length."""
    return df.dropDuplicates(FEATURE_COLUMNS + ["label"]).drop("fwd_header_length_1")
