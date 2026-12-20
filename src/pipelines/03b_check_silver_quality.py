#!/usr/bin/env python3
"""Quality layer: validate Silver with Great Expectations before Gold is built.

Run it inside the stack, after 03_build_silver.py:
    docker compose exec notebook python src/pipelines/03b_check_silver_quality.py
    docker compose exec notebook python src/pipelines/03b_check_silver_quality.py --include-bronze

This step only reads: no row is filtered, fixed or written back.

- Silver machine_meta is checked row by row. machine_usage (247 M rows) is checked
  through an exact profile: Spark counts, per trace_day, the rows breaking each rule
  and the duplicate keys; GX then requires every count to be 0.
- Silver machine_meta and machine_usage are checked against their suites. A failed
  critical rule stops the pipeline: the script ends with exit code 1, and Gold must
  not be built. Failed warnings are reported and the script ends with exit code 0.
- --include-bronze adds light structure checks on Bronze (1 % sample of machine_usage),
  as warnings only.
- The Data Docs (HTML) are written in gx/uncommitted/data_docs/local_site/index.html,
  and a JSON summary in reports/validation/03b_silver_quality.json.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from cloudopt.quality import (  # noqa: E402
    TableCheck,
    bronze_expectations,
    data_docs_index,
    get_context,
    load_contract,
    run_table_check,
    silver_meta_expectations,
    summarize_checkpoint,
    usage_profile,
    usage_profile_expectations,
)
from cloudopt.silver import latest_delta_version, read_delta  # noqa: E402
from cloudopt.spark import build_spark_session  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

DEFAULT_BRONZE_ROOT = os.environ.get("CLOUDOPT_BRONZE_ROOT", "s3a://cloudopt-bronze")
DEFAULT_SILVER_ROOT = os.environ.get("CLOUDOPT_SILVER_ROOT", "s3a://cloudopt-silver")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--silver-root", default=DEFAULT_SILVER_ROOT, help="default: %(default)s")
    parser.add_argument("--bronze-root", default=DEFAULT_BRONZE_ROOT, help="default: %(default)s")
    parser.add_argument(
        "--include-bronze",
        action="store_true",
        help="also run the Bronze structure checks (warnings only, reads Bronze in full)",
    )
    parser.add_argument("--bronze-sample", type=float, default=0.01, help="fraction of Bronze usage checked (default: %(default)s)")
    parser.add_argument("--contracts-dir", type=Path, default=PROJECT_ROOT / "contracts")
    parser.add_argument("--gx-root", type=Path, default=PROJECT_ROOT, help="folder that holds gx/")
    parser.add_argument("--no-data-docs", action="store_true", help="skip the HTML Data Docs")
    parser.add_argument(
        "--report",
        type=Path,
        default=PROJECT_ROOT / "reports/validation/03b_silver_quality.json",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    silver_root = args.silver_root.rstrip("/")
    bronze_root = args.bronze_root.rstrip("/")

    spark = build_spark_session("cloudopt-silver-quality")
    spark.sparkContext.setLogLevel("WARN")
    context = get_context(args.gx_root)

    usage_contract = load_contract(args.contracts_dir, "silver_machine_usage")
    checks: list[tuple[str, str, TableCheck]] = []
    if args.include_bronze:
        for name in ("machine_meta", "machine_usage"):
            checks.append(("bronze", f"{bronze_root}/{name}", TableCheck(f"bronze_{name}", bronze_expectations(name))))
    checks += [
        (
            "silver",
            f"{silver_root}/machine_meta",
            TableCheck(
                "silver_machine_meta",
                silver_meta_expectations(load_contract(args.contracts_dir, "silver_machine_meta")),
            ),
        ),
        (
            "silver",
            f"{silver_root}/machine_usage",
            TableCheck("silver_machine_usage", usage_profile_expectations(usage_contract)),
        ),
    ]

    report: dict[str, object] = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "silver_root": silver_root,
        "tables": {},
    }
    for layer, path, check in checks:
        # Validate one pinned Delta version, and record it: Gold can then check that
        # the Silver version it reads is the one that passed.
        version = latest_delta_version(spark, path)
        df = read_delta(spark, path, version)
        print(f"[{check.suite_name}] {path}@v{version}: {len(check.expectations)} expectations")
        if check.suite_name == "silver_machine_usage":
            # Spark counts the violations day by day (partition pruning: about 31 M rows
            # per pass), then GX validates the small profile. See cloudopt.quality.
            days = sorted(row[0] for row in df.select("trace_day").distinct().collect())
            rows = []
            for day in days:
                print(f"    trace_day={day}: counting violations")
                rows += usage_profile(df.filter(F.col("trace_day") == day), usage_contract).collect()
            profile = spark.createDataFrame(rows) if rows else None
            if profile is None:
                raise SystemExit(f"{path} is empty")
            summary = summarize_checkpoint(
                run_table_check(context, check, profile, build_data_docs=not args.no_data_docs)
            )
            summary["profile_by_trace_day"] = [row.asDict() for row in rows]
        else:
            if layer == "bronze" and check.suite_name.endswith("machine_usage"):
                # Bronze is only reported: a 1 % sample is enough to see the anomalies.
                df = df.sample(fraction=args.bronze_sample, seed=42)
            summary = summarize_checkpoint(
                run_table_check(context, check, df, build_data_docs=not args.no_data_docs)
            )
        if layer == "bronze":
            # Bronze is reported, never blocking.
            summary["blocking"] = False
        summary.update({"layer": layer, "path": path, "delta_version": version})
        report["tables"][check.suite_name] = summary
        print(
            f"[{check.suite_name}] evaluated={summary['evaluated']} "
            f"failed_critical={summary['failed_critical']} failed_warning={summary['failed_warning']}"
        )
        for failure in summary["failures"]:
            print(
                f"    {failure['severity']:8} {failure['expectation']} {failure['kwargs']} "
                f"unexpected={failure['unexpected_count']} observed={failure['observed_value']}"
            )

    blocking = [name for name, summary in report["tables"].items() if summary["blocking"]]
    report["passed"] = not blocking
    report["blocking_tables"] = blocking
    report["data_docs"] = None if args.no_data_docs else data_docs_index(context)

    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2, ensure_ascii=False, default=str) + "\n")
    print(f"Report: {args.report}")
    if report["data_docs"]:
        print(f"Data Docs: {report['data_docs']}")
    spark.stop()

    if blocking:
        print(f"QUALITY CHECK FAILED (critical rules) on: {', '.join(blocking)}. Do not build Gold.")
        return 1
    print("QUALITY CHECK PASSED: Silver can go to Gold.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
