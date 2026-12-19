from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

os.environ.setdefault("CLOUDOPT_SPARK_MASTER", "local[2]")
os.environ.setdefault("CLOUDOPT_SPARK_DRIVER_MEMORY", "2g")
os.environ.setdefault("CLOUDOPT_SHUFFLE_PARTITIONS", "4")

from cloudopt.spark import build_spark_session  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    session = build_spark_session("cloudopt-tests")
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
