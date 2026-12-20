#!/usr/bin/env python3
"""Phase 6, step 1: extract the slice of the trace that the replay sends to Kafka.

    docker compose exec notebook python src/pipelines/06a_prepare_replay.py
    docker compose exec notebook python src/pipelines/06a_prepare_replay.py --machines 300 --day 7

Reads   s3a://cloudopt-silver/machine_usage (trace day ``--day``, the test day by default:
        the model never saw it)
Writes  data/stream/replay/  (Parquet, sorted by event time, one file)
        data/stream/replay.json  (what was extracted: machines, rows, time range)

``--machines`` machines are drawn at random with a fixed seed among those measured that
day. The replay (06b) reads this file without Spark, so it can run on the host or in any
container with pyarrow.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from cloudopt.gold import SILVER_USAGE_COLUMNS, TRACE_DAY_SECONDS  # noqa: E402
from cloudopt.silver import latest_delta_version, read_delta  # noqa: E402
from cloudopt.spark import build_spark_session  # noqa: E402

DEFAULT_SILVER_ROOT = os.environ.get("CLOUDOPT_SILVER_ROOT", "s3a://cloudopt-silver")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--silver-root", default=DEFAULT_SILVER_ROOT)
    parser.add_argument("--day", type=int, default=7, help="trace day to replay (default: %(default)s, test day)")
    parser.add_argument("--machines", type=int, default=300, help="machines to replay (default: %(default)s)")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output", type=Path, default=PROJECT_ROOT / "data/stream/replay")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = build_spark_session("cloudopt-06a-prepare-replay", {"spark.sql.shuffle.partitions": "8"})
    spark.sparkContext.setLogLevel("WARN")
    source = f"{args.silver_root.rstrip('/')}/machine_usage"
    version = latest_delta_version(spark, source)
    usage = read_delta(spark, source, version).filter(F.col("trace_day") == args.day)

    machines = (
        usage.select("machine_id").distinct()
        .orderBy(F.rand(args.seed)).limit(args.machines)
    )
    chosen = sorted(row["machine_id"] for row in machines.collect())
    if not chosen:
        raise SystemExit(f"[06a] no machine measured on trace day {args.day}")
    rows = (
        usage.filter(F.col("machine_id").isin(chosen))
        .select(*SILVER_USAGE_COLUMNS)
        .orderBy("event_time_s", "machine_id")
        .coalesce(1)
    )
    if args.output.exists():
        shutil.rmtree(args.output)
    rows.write.parquet(f"file://{args.output}")

    stats = spark.read.parquet(f"file://{args.output}").agg(
        F.count(F.lit(1)).alias("rows"),
        F.min("event_time_s").alias("first_event_time_s"),
        F.max("event_time_s").alias("last_event_time_s"),
        F.sum((F.col("cpu_util_percent") >= 80).cast("long")).alias("rows_cpu_ge_80"),
    ).first().asDict()
    summary = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "source": source,
        "source_delta_version": version,
        "trace_day": args.day,
        "day_starts_at_s": args.day * TRACE_DAY_SECONDS,
        "seed": args.seed,
        "machine_count": len(chosen),
        "machines": chosen,
        **stats,
        "output": str(args.output.relative_to(PROJECT_ROOT)),
    }
    (args.output.parent / "replay.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps({k: v for k, v in summary.items() if k != "machines"}, indent=2), flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
