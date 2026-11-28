"""Schema, header CSV và các bảng tra cứu (không cần Spark)."""
import glob
import os

import pytest

from cleaning_rules import EXPECTED_HEADER, header_mismatches
from config import LOCAL_RAW_DIR
from dimensions import ATTACK_CATEGORIES, PORT_SERVICES, SESSION_WINDOWS, FILE_WINDOWS
from schema import COLUMNS, LABEL_TO_CATEGORY, normalize_header


def original_header(names=EXPECTED_HEADER):
    """Header giống file gốc: cột fwd_header_length_1 có tên trùng 'Fwd Header Length'."""
    return ",".join(" Fwd Header Length" if n == "fwd_header_length_1" else n for n in names)


def test_schema_has_79_unique_columns_with_label_last():
    names = [name for name, _ in COLUMNS]
    assert len(names) == 79
    assert len(set(names)) == 79
    assert names[-1] == "label"


@pytest.mark.parametrize("raw, expected", [
    (" Destination Port", "destination_port"),
    ("Flow Bytes/s", "flow_bytes_s"),
    ("Fwd Avg Bytes/Bulk", "fwd_avg_bytes_bulk"),
    (" Down/Up Ratio", "down_up_ratio"),
    ("Init_Win_bytes_forward", "init_win_bytes_forward"),
    ("Total Length of Fwd Packets", "total_length_of_fwd_packets"),
])
def test_normalize_header(raw, expected):
    assert normalize_header(raw) == expected


def test_header_matches_schema():
    assert header_mismatches(original_header()) == []


def test_header_detects_swapped_columns():
    names = list(EXPECTED_HEADER)
    names[1], names[2] = names[2], names[1]
    positions = [pos for pos, _, _ in header_mismatches(original_header(names))]
    assert positions == [1, 2]


def test_header_detects_missing_column():
    names = [n for n in EXPECTED_HEADER if n != "label"]
    assert header_mismatches(original_header(names)) == [(None, "78 cột", "79 cột")]


@pytest.mark.skipif(not glob.glob(os.path.join(LOCAL_RAW_DIR, "*.csv")), reason="không có data/raw_data")
def test_raw_files_have_expected_header():
    for path in glob.glob(os.path.join(LOCAL_RAW_DIR, "*.csv")):
        with open(path, encoding="utf-8", errors="replace") as f:
            assert header_mismatches(f.readline().rstrip("\r\n")) == [], path


def test_labels_map_to_every_attack_category():
    assert len(LABEL_TO_CATEGORY) == 15
    assert set(LABEL_TO_CATEGORY.values()) == {c for c, _, _ in ATTACK_CATEGORIES}


def test_port_dimension_is_unique_and_valid():
    ports = [p for p, _, _ in PORT_SERVICES]
    assert len(ports) == len(set(ports))
    assert all(0 <= p <= 65535 for p in ports)


def test_time_windows_are_valid():
    for start, end in list(SESSION_WINDOWS.values()) + list(FILE_WINDOWS.values()):
        assert 0 <= start < end <= 24 * 60
    # 2 file chiều thứ 6 không chồng giờ nhau
    (s1, e1), (s2, e2) = sorted(FILE_WINDOWS.values())
    assert e1 <= s2
