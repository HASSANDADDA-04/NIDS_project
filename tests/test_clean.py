"""Tests du nettoyage sur un petit jeu de données construit en mémoire.

Ces données sont SYNTHÉTIQUES et servent uniquement de test : elles ne
représentent pas le dataset réel et ne sont jamais écrites dans data/raw.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.common.schema import LABEL_COLUMN, TARGET_COLUMN
from src.dataframe.clean import build_clean_frame


def build_messy_frame(spark):
    """Reproduit les défauts observés dans les CSV : espaces, Inf, doublons."""
    rows = [
        ("  Destination Port ", 80, 1.5, " BENIGN "),
        (None, 443, 2.0, "benign"),
        (None, 8080, float("inf"), "DoS Hulk"),
        (None, 22, None, "PortScan"),
        (None, 443, 2.0, "benign"),  # doublon exact de la ligne 2
    ]
    return spark.createDataFrame(rows, "c1 string, destination_port int, flow_bytes_s double, label string")


def test_columns_are_standardized_and_label_is_trimmed(spark):
    cleaned = build_clean_frame(build_messy_frame(spark))
    assert "destination_port" in cleaned.columns
    assert LABEL_COLUMN in cleaned.columns
    assert cleaned.filter(f"{LABEL_COLUMN} = 'BENIGN'").count() >= 1


def test_infinite_values_are_removed(spark):
    cleaned = build_clean_frame(build_messy_frame(spark))
    # La ligne DoS Hulk contient +Inf : elle doit être écartée.
    assert cleaned.filter(f"{LABEL_COLUMN} = 'DoS Hulk'").count() == 0


def test_duplicates_are_dropped(spark):
    cleaned = build_clean_frame(build_messy_frame(spark), drop_duplicates=True)
    assert cleaned.count() == 2


def test_binary_target_is_created(spark):
    cleaned = build_clean_frame(build_messy_frame(spark))
    values = {row[TARGET_COLUMN] for row in cleaned.select(TARGET_COLUMN).collect()}
    assert values <= {0, 1}
