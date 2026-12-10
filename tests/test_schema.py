"""Tests des règles de schéma et de labellisation."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.common.schema import (
    BENIGN,
    feature_columns,
    is_attack,
    normalize_label,
    standardize_name,
    to_binary,
)


def test_standardize_name():
    assert standardize_name("  Destination Port ") == "destination_port"
    assert standardize_name("Flow Bytes/s") == "flow_bytes_s"
    assert standardize_name("Fwd Header Length.1") == "fwd_header_length_1"


def test_normalize_label():
    assert normalize_label(" benign ") == BENIGN
    assert normalize_label("DoS Hulk") == "DoS Hulk"
    assert normalize_label("") is None
    assert normalize_label(None) is None


def test_binary_target():
    assert to_binary("BENIGN") == 0
    assert to_binary("benign") == 0
    assert to_binary("DoS Hulk") == 1
    assert to_binary("PortScan") == 1
    assert is_attack("DDoS") is True
    assert is_attack("BENIGN") is False


def test_feature_columns_excludes_label_and_identifiers(spark):
    df = spark.createDataFrame(
        [(10, 80, 1.5, "BENIGN", 0)],
        "flow_duration int, destination_port int, flow_bytes_s double, label string, label_binaire int",
    )
    assert feature_columns(df) == ["flow_duration", "destination_port", "flow_bytes_s"]


if __name__ == "__main__":
    test_standardize_name()
    test_normalize_label()
    test_binary_target()
    print("tests de schéma : OK (test Spark à lancer via pytest)")
