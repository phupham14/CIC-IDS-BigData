"""
Fixture dùng chung cho unit test. Chạy trong container jupyter (có sẵn PySpark):

    docker exec jupyter python3 -m pytest /opt/project/tests -q

SparkSession chạy local[2], catalog in-memory, tắt event log -> không cần HDFS / Hive metastore.
"""
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "spark"))

from pyspark.sql import SparkSession, functions as F  # noqa: E402
from pyspark.sql.types import DoubleType  # noqa: E402

from cleaning_rules import (add_source_metadata, add_seq_index, normalize_labels,  # noqa: E402
                            drop_null_inf, drop_negative, drop_duplicate_flows)
from dimensions import port_service_df  # noqa: E402
from features import add_pseudo_time, add_port_features, add_traffic_features  # noqa: E402
from schema import COLUMNS, RAW_SCHEMA  # noqa: E402

MONDAY_PATH = "hdfs://namenode:9000/cic-ids2017/raw/monday/Monday-WorkingHours.pcap_ISCX.csv"


@pytest.fixture(scope="session")
def spark():
    session = (SparkSession.builder
               .master("local[2]")
               .appName("unit-tests")
               .config("spark.sql.catalogImplementation", "in-memory")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.ui.enabled", "false")
               # spark-defaults.conf bật event log ghi lên hdfs://namenode/spark-events
               .config("spark.eventLog.enabled", "false")
               .getOrCreate())
    yield session
    session.stop()


@pytest.fixture
def make_raw(spark):
    """Tạo DataFrame theo RAW_SCHEMA: mọi feature = 1 (port 80, label BENIGN), ghi đè bằng dict.
    flow_duration mặc định = số thứ tự dòng + 1 để các dòng không bị coi là trùng."""
    def build(rows):
        data = []
        for i, overrides in enumerate(rows):
            row = {name: (1.0 if dtype == DoubleType() else 1) for name, dtype in COLUMNS}
            row.update(destination_port=80, flow_duration=i + 1, label="BENIGN")
            row.update(overrides)
            data.append(tuple(row[name] for name, _ in COLUMNS))
        return spark.createDataFrame(data, RAW_SCHEMA)
    return build


def materialize(spark, df):
    """Cắt lineage giống pipeline thật (cleaning ghi Parquet, transform đọc lại).
    Nếu không, Catalyst suy luận constraint từ ~80 cột dropna/filter khi JOIN -> treo nhiều phút."""
    return spark.createDataFrame(df.collect(), df.schema)


@pytest.fixture
def make_flows(spark, make_raw):
    """Chạy dữ liệu giả qua đúng các hàm của cleaning.py + transform.py -> giống bảng flows."""
    def build(rows, path=MONDAY_PATH):
        df = add_source_metadata(make_raw(rows), path=F.lit(path))
        df = add_seq_index(df)
        df = drop_duplicate_flows(drop_negative(drop_null_inf(normalize_labels(df))))
        df = materialize(spark, df)                        # = processed/cleaned_spark
        df = add_pseudo_time(df)
        df = add_port_features(df, port_service_df(spark))
        return materialize(spark, add_traffic_features(df).drop("file_rows"))   # = bảng flows
    return build
