"""Create a consistently configured local Spark session for CloudOpt."""

from __future__ import annotations

import os
import sys
from pathlib import Path


def configure_java() -> str | None:
    """Prefer Java 21 locally before PySpark starts its JVM gateway."""
    configured = os.environ.get("JAVA_HOME")
    if configured and Path(configured, "bin", "java").exists():
        return configured

    candidates = (
        "/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home",
        "/usr/local/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home",
        "/usr/lib/jvm/java-21-openjdk-arm64",
        "/usr/lib/jvm/java-21-openjdk-amd64",
    )
    for candidate in candidates:
        if Path(candidate, "bin", "java").exists():
            os.environ["JAVA_HOME"] = candidate
            os.environ["PATH"] = f"{candidate}/bin:{os.environ.get('PATH', '')}"
            return candidate
    return None


configure_java()

from pyspark.sql import SparkSession  # noqa: E402


def build_spark_session(app_name: str, extra_conf: dict[str, str] | None = None) -> SparkSession:
    """Return the Spark session used by batch preprocessing pipelines.

    ``extra_conf`` is applied before the JVM starts, so it can hold JVM options.
    """
    # Keep Python workers aligned with the active virtual environment. macOS can
    # otherwise fall back to the Command Line Tools Python, which is incompatible
    # with the PySpark package installed in this project.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    builder = SparkSession.builder
    for key, value in (extra_conf or {}).items():
        builder = builder.config(key, value)
    return (
        builder
        .appName(app_name)
        .master(os.environ.get("CLOUDOPT_SPARK_MASTER", "local[4]"))
        .config("spark.driver.memory", os.environ.get("CLOUDOPT_SPARK_DRIVER_MEMORY", "8g"))
        .config("spark.sql.shuffle.partitions", os.environ.get("CLOUDOPT_SHUFFLE_PARTITIONS", "400"))
        .config("spark.sql.files.maxPartitionBytes", "64m")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.pyspark.python", os.environ["PYSPARK_PYTHON"])
        .config("spark.pyspark.driver.python", os.environ["PYSPARK_DRIVER_PYTHON"])
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
