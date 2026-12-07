#!/usr/bin/env python3
"""Create the first reproducible structural profile of the Alibaba 2018 trace."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)


MACHINE_META_SCHEMA = StructType(
    [
        StructField("machine_id", StringType(), True),
        StructField("time_stamp", LongType(), True),
        StructField("failure_domain_1", LongType(), True),
        StructField("failure_domain_2", StringType(), True),
        StructField("cpu_num", LongType(), True),
        StructField("mem_size", LongType(), True),
        StructField("status", StringType(), True),
    ]
)

MACHINE_USAGE_SCHEMA = StructType(
    [
        StructField("machine_id", StringType(), True),
        StructField("time_stamp", DoubleType(), True),
        StructField("cpu_util_percent", LongType(), True),
        StructField("mem_util_percent", LongType(), True),
        StructField("mem_gps", DoubleType(), True),
        StructField("mkpi", LongType(), True),
        StructField("net_in", DoubleType(), True),
        StructField("net_out", DoubleType(), True),
        StructField("disk_io_percent", DoubleType(), True),
    ]
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--meta", required=True, help="Path to machine_meta.csv")
    parser.add_argument("--usage", required=True, help="Path to machine_usage.csv")
    parser.add_argument("--output", required=True, help="Path to the output JSON report")
    return parser.parse_args()


def scalar_row(row) -> dict:
    return {key: value for key, value in row.asDict().items()}


def null_count(column: str):
    return F.sum(F.when(F.col(column).isNull(), 1).otherwise(0)).alias(
        f"{column}_null_count"
    )


def invalid_percentage_count(column: str):
    return F.sum(
        F.when(
            F.col(column).isNotNull()
            & ((F.col(column) < 0) | (F.col(column) > 100)),
            1,
        ).otherwise(0)
    ).alias(f"{column}_invalid_count")


def main() -> None:
    args = parse_args()
    spark = (
        SparkSession.builder.appName("cloudopt-01-profile-structure")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    meta = (
        spark.read.option("header", "false")
        .schema(MACHINE_META_SCHEMA)
        .csv(args.meta)
    )
    usage = (
        spark.read.option("header", "false")
        .schema(MACHINE_USAGE_SCHEMA)
        .csv(args.usage)
    )

    meta_columns = [field.name for field in MACHINE_META_SCHEMA]
    usage_columns = [field.name for field in MACHINE_USAGE_SCHEMA]

    meta_summary = scalar_row(
        meta.agg(
            F.count("*").alias("row_count"),
            F.approx_count_distinct("machine_id").alias("approx_machine_count"),
            F.min("time_stamp").alias("min_time_stamp"),
            F.max("time_stamp").alias("max_time_stamp"),
            *[null_count(column) for column in meta_columns],
        ).first()
    )

    usage_summary = scalar_row(
        usage.agg(
            F.count("*").alias("row_count"),
            F.approx_count_distinct("machine_id").alias("approx_machine_count"),
            F.min("time_stamp").alias("min_time_stamp"),
            F.max("time_stamp").alias("max_time_stamp"),
            F.min("cpu_util_percent").alias("cpu_min"),
            F.max("cpu_util_percent").alias("cpu_max"),
            F.min("mem_util_percent").alias("mem_min"),
            F.max("mem_util_percent").alias("mem_max"),
            *[null_count(column) for column in usage_columns],
            invalid_percentage_count("cpu_util_percent"),
            invalid_percentage_count("mem_util_percent"),
            invalid_percentage_count("disk_io_percent"),
        ).first()
    )

    status_counts = [
        scalar_row(row)
        for row in meta.groupBy("status").count().orderBy(F.desc("count")).collect()
    ]

    report = {
        "machine_meta": {
            "grain": "one machine metadata event at one time_stamp",
            "columns": meta_columns,
            "summary": meta_summary,
            "status_counts": status_counts,
        },
        "machine_usage": {
            "grain": "one machine resource observation at one time_stamp",
            "columns": usage_columns,
            "summary": usage_summary,
        },
    }

    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(
        json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )

    print(json.dumps(report, indent=2, sort_keys=True))
    spark.stop()


if __name__ == "__main__":
    main()
