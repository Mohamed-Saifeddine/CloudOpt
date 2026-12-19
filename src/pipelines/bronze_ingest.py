#!/usr/bin/env python3
"""Ingest the raw Alibaba CSV files into the Bronze layer (Delta, in MinIO by default).

Run it inside the stack, where Delta and s3a:// are configured:
    docker compose exec notebook python src/pipelines/bronze_ingest.py
    docker compose exec notebook python src/pipelines/bronze_ingest.py --tables machine_meta

Every line of the CSV files is kept. The script writes one Delta table per source
(s3a://cloudopt-bronze/machine_meta, s3a://cloudopt-bronze/machine_usage) and a JSON
report with the row counts read back from Delta.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from cloudopt.bronze import (  # noqa: E402
    BRONZE_TABLES,
    build_bronze_frame,
    summarize_delta_table,
    write_delta,
)
from cloudopt.spark import build_spark_session  # noqa: E402

DEFAULT_BRONZE_ROOT = os.environ.get("CLOUDOPT_BRONZE_ROOT", "s3a://cloudopt-bronze")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--raw-dir", type=Path, default=PROJECT_ROOT / "data/raw/extracted")
    parser.add_argument(
        "--bronze-root",
        default=DEFAULT_BRONZE_ROOT,
        help="Bronze location, s3a://... or a local folder (default: %(default)s)",
    )
    parser.add_argument(
        "--tables",
        nargs="+",
        choices=sorted(BRONZE_TABLES),
        default=["machine_meta", "machine_usage"],
    )
    parser.add_argument(
        "--mode",
        choices=["overwrite", "append"],
        default="overwrite",
        help="overwrite (default) reloads the table; the old version stays in the Delta history",
    )
    parser.add_argument(
        "--report",
        type=Path,
        default=PROJECT_ROOT / "reports/validation/02_bronze_ingestion.json",
    )
    parser.add_argument(
        "--download-manifest",
        type=Path,
        default=PROJECT_ROOT / "data/raw/download_manifest.json",
        help="Checksums written by scripts/download_alibaba_trace.py, copied into the report if present",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    sources = {name: args.raw_dir / BRONZE_TABLES[name].file_name for name in args.tables}
    missing = [str(path) for path in sources.values() if not path.exists()]
    if missing:
        raise SystemExit(
            "Raw files missing: " + ", ".join(missing) + "\n"
            "Run first: python scripts/download_alibaba_trace.py --extract"
        )

    run_id = uuid.uuid4().hex
    ingested_at = datetime.now(timezone.utc).replace(microsecond=0)
    bronze_root = args.bronze_root.rstrip("/")

    spark = build_spark_session("cloudopt-bronze-ingest")
    spark.sparkContext.setLogLevel("WARN")
    print(f"Spark {spark.version}; run_id={run_id}; target={bronze_root}")

    # Keep the entries of tables that this run does not reload.
    previous = json.loads(args.report.read_text()) if args.report.exists() else {}
    report: dict[str, object] = {
        "last_run_id": run_id,
        "bronze_root": bronze_root,
        "tables": previous.get("tables", {}),
    }
    for name, path in sources.items():
        table = BRONZE_TABLES[name]
        target = f"{bronze_root}/{name}"
        print(f"[{name}] {path} -> {target}")
        frame = build_bronze_frame(spark, str(path.resolve()), table, run_id, ingested_at)
        write_delta(frame, target, args.mode, run_id)
        summary = summarize_delta_table(spark, target)
        summary.update(
            {
                "run_id": run_id,
                "ingested_at": ingested_at.isoformat(),
                "mode": args.mode,
                "source_path": str(path),
                "source_bytes": path.stat().st_size,
                "target": target,
            }
        )
        report["tables"][name] = summary
        print(
            f"[{name}] rows={summary['rows']:,} corrupt={summary['corrupt_rows']:,} "
            f"null_machine_id={summary['null_machine_id_rows']:,} delta_version={summary['delta_version']}"
        )

    if args.download_manifest.exists():
        report["download_manifest"] = json.loads(args.download_manifest.read_text())

    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
    print(f"Report: {args.report}")
    spark.stop()


if __name__ == "__main__":
    main()
