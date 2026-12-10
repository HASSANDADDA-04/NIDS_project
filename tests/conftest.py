"""Fixtures partagées par les tests : une seule SparkSession locale."""

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


@pytest.fixture(scope="session")
def spark():
    from src.common.spark_session import get_spark

    session = get_spark("NIDS-tests", "local[1]")
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
