#!/usr/bin/env python3
"""Build CloudOpt's Gold layer (Delta) from the Silver Delta tables.

Run it inside the stack, after 03b_check_silver_quality.py has passed:
    docker compose exec notebook python src/pipelines/04_build_gold.py
    docker compose exec notebook python src/pipelines/04_build_gold.py --steps fact,cube
    docker compose exec notebook python src/pipelines/04_build_gold.py --steps features --days 6,7
    docker compose exec notebook python src/pipelines/04_build_gold.py --resume

A long run is best started detached, with its log in a file, so that closing the
terminal does not stop it:
    docker compose exec -d notebook sh -c "python src/pipelines/04_build_gold.py --resume > reports/validation/04_gold_build.log 2>&1"

Reads   s3a://cloudopt-silver/machine_usage and s3a://cloudopt-silver/machine_meta
Writes  s3a://cloudopt-gold/fact_usage_hourly   (partitioned by trace_day)
        s3a://cloudopt-gold/usage_cube          (partitioned by grain)
        s3a://cloudopt-gold/overload_features   (partitioned by dataset_split, trace_day)

The rules are in ``cloudopt.gold``. Memory: Spark has 2 GB on 2 cores, so the job
never caches and works in slices: the hourly fact and the features one trace day at
a time (the features also in machine batches), the cube one grain at a time and its
machine grains in machine batches. Each slice gives exactly the rows one pass would.

The report (reports/validation/04_gold_build.json) is read back from Delta, and the
script stops with exit code 1 if Gold does not account for every Silver row:
the hourly fact and each cube grain must count the Silver rows, and
overload_features must hold one row per Silver row.

Load the analytics tables into PostgreSQL afterwards with 04b_load_gold_postgres.py.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from cloudopt.gold import (  # noqa: E402
    CUBE_GRAINS,
    GLOBAL_GRAINS,
    MACHINE_GRAINS,
    build_fact_usage_hourly,
    build_usage_cube,
    overload_features_for_day,
)
from cloudopt.silver import latest_delta_version, machine_batch, read_delta  # noqa: E402
from cloudopt.spark import build_spark_session  # noqa: E402

DEFAULT_SILVER_ROOT = os.environ.get("CLOUDOPT_SILVER_ROOT", "s3a://cloudopt-silver")
DEFAULT_GOLD_ROOT = os.environ.get("CLOUDOPT_GOLD_ROOT", "s3a://cloudopt-gold")
STEPS = ("fact", "cube", "features")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--silver-root", default=DEFAULT_SILVER_ROOT, help="default: %(default)s")
    parser.add_argument("--gold-root", default=DEFAULT_GOLD_ROOT, help="default: %(default)s")
    parser.add_argument("--steps", default=",".join(STEPS), help="comma-separated subset of %(default)s")
    parser.add_argument(
        "--days",
        default="",
        help="comma-separated trace days for fact and features (default: every day in Silver). "
        "Only those days are replaced; the cube is always rebuilt in full.",
    )
    parser.add_argument(
        "--feature-machine-batches",
        type=int,
        default=int(os.environ.get("CLOUDOPT_GOLD_FEATURE_BATCHES", "8")),
        help="machine batches per trace day for overload_features (default: %(default)s)",
    )
    parser.add_argument(
        "--cube-machine-batches",
        type=int,
        default=int(os.environ.get("CLOUDOPT_GOLD_CUBE_BATCHES", "16")),
        help="machine batches for the machine grains of the cube (default: %(default)s)",
    )
    parser.add_argument(
        "--resume",
        action="store_true",
        help="after a crash: skip the days of fact and features, and the cube, that Gold already "
        "holds in full for the current Silver rows; rebuild only the rest",
    )
    parser.add_argument("--report", type=Path, default=PROJECT_ROOT / "reports/validation/04_gold_build.json")
    args = parser.parse_args()
    args.steps = [step.strip() for step in args.steps.split(",") if step.strip()]
    unknown = sorted(set(args.steps) - set(STEPS))
    if unknown:
        parser.error(f"unknown steps {unknown}; expected a subset of {list(STEPS)}")
    args.days = sorted({int(day) for day in args.days.split(",") if day.strip()})
    return args


def is_delta_table(spark: SparkSession, path: str) -> bool:
    from delta.tables import DeltaTable

    return DeltaTable.isDeltaTable(spark, path)


def write_gold(
    df: DataFrame,
    target: str,
    user_metadata: str,
    partition_by: list[str],
    *,
    mode: str,
    replace_where: str | None = None,
) -> None:
    """``replace`` rewrites the whole table (schema too), ``replace_where`` one slice, ``append`` adds."""
    writer = df.write.format("delta").option("userMetadata", user_metadata).partitionBy(*partition_by)
    if mode == "replace":
        writer = writer.mode("overwrite").option("overwriteSchema", "true")
    elif mode == "replace_where":
        writer = writer.mode("overwrite").option("replaceWhere", replace_where)
    elif mode == "append":
        writer = writer.mode("append")
    else:
        raise ValueError(mode)
    writer.save(target)


def slice_mode(spark: SparkSession, target: str, full_refresh: bool, first_write: bool, first_of_day: bool) -> str:
    if first_write and (full_refresh or not is_delta_table(spark, target)):
        return "replace"
    return "replace_where" if first_of_day else "append"


def complete_days(spark: SparkSession, target: str, silver_day_rows: dict[int, int], measure: str | None) -> set[int]:
    """Days whose Gold rows (or summed ``measure``) equal the Silver rows of that day."""
    if not is_delta_table(spark, target):
        return set()
    total = F.sum(measure) if measure else F.count(F.lit(1))
    found = {
        int(row["trace_day"]): int(row["n"] or 0)
        for row in read_delta(spark, target).groupBy("trace_day").agg(total.alias("n")).collect()
    }
    return {day for day, rows in silver_day_rows.items() if found.get(day) == rows}


def cube_is_complete(spark: SparkSession, target: str, silver_rows: int) -> bool:
    if not is_delta_table(spark, target):
        return False
    found = {
        row["grain"]: int(row["n"] or 0)
        for row in read_delta(spark, target).groupBy("grain").agg(F.sum("measure_count").alias("n")).collect()
    }
    return all(found.get(grain) == silver_rows for grain in CUBE_GRAINS)


def log(message: str, started: float) -> None:
    print(f"[{time.monotonic() - started:7.0f} s] {message}", flush=True)


def main() -> int:
    args = parse_args()
    silver_root = args.silver_root.rstrip("/")
    gold_root = args.gold_root.rstrip("/")
    run_id = uuid.uuid4().hex
    started = time.monotonic()

    spark = build_spark_session("cloudopt-build-gold")
    spark.sparkContext.setLogLevel("WARN")
    # The feature windows hold one (machine, continuity segment) of one trace day at a
    # time: at most 8 640 + 210 rows of ~20 columns, a few MB. Spark's default spills
    # such a window to disk past 4 096 rows, then opens one spill reader per window
    # frame, which ran the 2 GB heap out of memory. Keep the window in memory instead.
    spark.conf.set("spark.sql.windowExec.buffer.in.memory.threshold", "100000")
    print(f"Spark {spark.version}; run_id={run_id}; {silver_root} -> {gold_root}; steps={args.steps}")

    # Pin the Silver versions: every slice and every check reads the same snapshot.
    silver = {name: f"{silver_root}/{name}" for name in ("machine_usage", "machine_meta")}
    versions = {name: latest_delta_version(spark, path) for name, path in silver.items()}
    usage = read_delta(spark, silver["machine_usage"], versions["machine_usage"])
    meta = read_delta(spark, silver["machine_meta"], versions["machine_meta"])
    lineage = (
        f"gold_build run_id={run_id} "
        f"silver.machine_usage@v{versions['machine_usage']} silver.machine_meta@v{versions['machine_meta']}"
    )

    silver_day_rows = {
        int(row["trace_day"]): int(row["count"])
        for row in usage.groupBy("trace_day").count().collect()
    }
    silver_rows = sum(silver_day_rows.values())
    log(f"Silver machine_usage v{versions['machine_usage']}: {silver_rows:,} rows, days {sorted(silver_day_rows)}", started)

    missing_days = sorted(set(args.days) - set(silver_day_rows))
    if missing_days:
        raise SystemExit(f"Trace days not in Silver: {missing_days}")
    days = args.days or sorted(silver_day_rows)
    full_refresh = not args.days and not args.resume

    targets = {name: f"{gold_root}/{name}" for name in ("fact_usage_hourly", "usage_cube", "overload_features")}

    fact_days, feature_days, rebuild_cube = days, days, True
    if args.resume:
        done = complete_days(spark, targets["fact_usage_hourly"], silver_day_rows, "measure_count")
        fact_days = [day for day in days if day not in done]
        done = complete_days(spark, targets["overload_features"], silver_day_rows, None)
        feature_days = [day for day in days if day not in done]
        rebuild_cube = not cube_is_complete(spark, targets["usage_cube"], silver_rows)
        log(f"Resume: fact days to build {fact_days}, feature days to build {feature_days}, "
            f"cube {'to rebuild' if rebuild_cube else 'complete'}", started)

    if "fact" in args.steps:
        target = targets["fact_usage_hourly"]
        for index, day in enumerate(fact_days):
            log(f"[fact_usage_hourly] trace_day={day} -> {target}", started)
            write_gold(
                build_fact_usage_hourly(usage.filter(F.col("trace_day") == day), meta).repartition(1),
                target,
                f"{lineage} trace_day={day}",
                ["trace_day"],
                mode=slice_mode(spark, target, full_refresh, index == 0, True),
                replace_where=f"trace_day = {day}",
            )

    if "cube" in args.steps and rebuild_cube:
        target = targets["usage_cube"]
        first = True
        for grain in GLOBAL_GRAINS:
            log(f"[usage_cube] grain={grain} -> {target}", started)
            write_gold(
                build_usage_cube(usage, meta, grain).repartition(1),
                target, f"{lineage} grain={grain}", ["grain"],
                mode="replace" if first else "append",
            )
            first = False
        batches = max(args.cube_machine_batches, 1)
        for grain in MACHINE_GRAINS:
            for batch in range(batches):
                log(f"[usage_cube] grain={grain} machine batch {batch + 1}/{batches}", started)
                write_gold(
                    build_usage_cube(machine_batch(usage, batch, batches), meta, grain).repartition(1),
                    target, f"{lineage} grain={grain} batch={batch + 1}/{batches}", ["grain"],
                    mode="append",
                )

    if "features" in args.steps:
        target = targets["overload_features"]
        batches = max(args.feature_machine_batches, 1)
        first_write = True
        for day in feature_days:
            for batch in range(batches):
                log(f"[overload_features] trace_day={day} machine batch {batch + 1}/{batches} -> {target}", started)
                write_gold(
                    overload_features_for_day(machine_batch(usage, batch, batches), meta, day),
                    target,
                    f"{lineage} trace_day={day} batch={batch + 1}/{batches}",
                    ["dataset_split", "trace_day"],
                    mode=slice_mode(spark, target, full_refresh, first_write, batch == 0),
                    replace_where=f"trace_day = {day}",
                )
                first_write = False

    # ------------------------------------------------------------------ report
    log("Reading Gold back from Delta for the report", started)
    report: dict = {
        "run_id": run_id,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "silver_root": silver_root,
        "gold_root": gold_root,
        "silver_versions": versions,
        "silver_rows": silver_rows,
        "silver_rows_by_day": {str(day): rows for day, rows in sorted(silver_day_rows.items())},
        "steps": args.steps,
        "days": days,
        "resumed": args.resume,
        "tables": {},
    }
    errors: list[str] = []
    # Days that must be complete now: every requested day (a resumed run checks them all).
    expected_days = {day: silver_day_rows[day] for day in days}

    if "fact" in args.steps:
        fact = read_delta(spark, targets["fact_usage_hourly"])
        by_day = {
            int(row["trace_day"]): (int(row["rows"]), int(row["measures"]))
            for row in fact.groupBy("trace_day")
            .agg(F.count(F.lit(1)).alias("rows"), F.sum("measure_count").alias("measures"))
            .collect()
        }
        for day, expected in expected_days.items():
            measures = by_day.get(day, (0, 0))[1]
            if measures != expected:
                errors.append(f"fact_usage_hourly day {day}: {measures:,} measures, Silver has {expected:,}")
        report["tables"]["fact_usage_hourly"] = {
            "target": targets["fact_usage_hourly"],
            "delta_version": latest_delta_version(spark, targets["fact_usage_hourly"]),
            "rows": sum(rows for rows, _ in by_day.values()),
            "rows_by_day": {str(day): rows for day, (rows, _) in sorted(by_day.items())},
            "measures": sum(measures for _, measures in by_day.values()),
        }

    if "cube" in args.steps:
        cube = read_delta(spark, targets["usage_cube"])
        grains = {
            row["grain"]: (int(row["rows"]), int(row["measures"]))
            for row in cube.groupBy("grain")
            .agg(F.count(F.lit(1)).alias("rows"), F.sum("measure_count").alias("measures"))
            .collect()
        }
        for grain in CUBE_GRAINS:
            measures = grains.get(grain, (0, 0))[1]
            if measures != silver_rows:
                errors.append(f"usage_cube grain {grain}: {measures:,} measures, Silver has {silver_rows:,}")
        report["tables"]["usage_cube"] = {
            "target": targets["usage_cube"],
            "delta_version": latest_delta_version(spark, targets["usage_cube"]),
            "rows_by_grain": {grain: rows for grain, (rows, _) in sorted(grains.items())},
            "cube_machine_batches": args.cube_machine_batches,
        }

    if "features" in args.steps:
        features = read_delta(spark, targets["overload_features"])
        by_day = {
            int(row["trace_day"]): int(row["count"])
            for row in features.groupBy("trace_day").count().collect()
        }
        for day, expected in expected_days.items():
            if by_day.get(day, 0) != expected:
                errors.append(f"overload_features day {day}: {by_day.get(day, 0):,} rows, Silver has {expected:,}")
        eligible = F.col("is_model_eligible")
        target_column = F.col("will_cpu_overload_next_5m")
        splits = [
            row.asDict()
            for row in features.groupBy("dataset_split")
            .agg(
                F.count(F.lit(1)).alias("rows"),
                F.sum(eligible.cast("long")).alias("eligible_rows"),
                F.sum((eligible & (target_column == 1)).cast("long")).alias("eligible_positive_rows"),
                F.sum(target_column.isNull().cast("long")).alias("null_target_rows"),
                F.sum((~F.col("has_sufficient_history")).cast("long")).alias("low_history_rows"),
                F.sum((~F.col("has_sufficient_future")).cast("long")).alias("low_future_rows"),
                F.sum(F.col("disk_io_percent").isNull().cast("long")).alias("null_disk_rows"),
                F.sum(F.col("meta_is_missing").cast("long")).alias("meta_missing_rows"),
                F.min("trace_day").alias("min_trace_day"),
                F.max("trace_day").alias("max_trace_day"),
            )
            .orderBy("dataset_split")
            .collect()
        ]
        for split in splits:
            split["eligible_positive_rate_pct"] = round(
                100 * (split["eligible_positive_rows"] or 0) / max(split["eligible_rows"] or 0, 1), 4
            )
        report["tables"]["overload_features"] = {
            "target": targets["overload_features"],
            "delta_version": latest_delta_version(spark, targets["overload_features"]),
            "rows": sum(by_day.values()),
            "rows_by_day": {str(day): rows for day, rows in sorted(by_day.items())},
            "column_count": len(features.columns),
            "splits": splits,
            "feature_machine_batches": args.feature_machine_batches,
        }

    report["checks"] = {"passed": not errors, "errors": errors}
    report["duration_seconds"] = round(time.monotonic() - started)
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2, ensure_ascii=False, default=str) + "\n")
    print(json.dumps(report, indent=2, ensure_ascii=False, default=str))
    print(f"Report: {args.report}")
    spark.stop()
    if errors:
        print("Gold FAILED the row checks:\n  " + "\n  ".join(errors), file=sys.stderr)
        return 1
    print("OK: Gold accounts for every Silver row")
    return 0


if __name__ == "__main__":
    sys.exit(main())
