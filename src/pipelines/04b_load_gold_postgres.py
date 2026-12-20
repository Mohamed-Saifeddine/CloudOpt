#!/usr/bin/env python3
"""Load the Gold analytics tables into PostgreSQL for Superset and Grafana.

Run it inside the stack, after 04_build_gold.py:
    docker compose exec notebook python src/pipelines/04b_load_gold_postgres.py

Copies   s3a://cloudopt-gold/fact_usage_hourly -> cloudopt.gold.fact_usage_hourly
         s3a://cloudopt-gold/usage_cube        -> cloudopt.gold.usage_cube

overload_features (one row per Silver row, about 247 M) stays in Delta: it feeds
MLlib, not the dashboards.

Each table is written through JDBC to a staging table, then swapped in with the old
one in a single transaction, so Superset and Grafana never see a half-loaded table.
The indexes are created on the new table, and the row count read back from
PostgreSQL must equal the Delta row count, or the script ends with exit code 1.

Connection: CLOUDOPT_DB_URL, CLOUDOPT_DB_USER and CLOUDOPT_DB_PASSWORD, set by
docker-compose for the notebook container from .env.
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

from cloudopt.silver import latest_delta_version, read_delta  # noqa: E402
from cloudopt.spark import build_spark_session  # noqa: E402

DEFAULT_GOLD_ROOT = os.environ.get("CLOUDOPT_GOLD_ROOT", "s3a://cloudopt-gold")
SCHEMA = "gold"
TABLES = {
    "fact_usage_hourly": [
        "CREATE INDEX ON {table} (hour_ts)",
        "CREATE INDEX ON {table} (machine_id, hour_ts)",
        "CREATE INDEX ON {table} (failure_domain_1, hour_ts)",
        "CREATE INDEX ON {table} (trace_day)",
    ],
    "usage_cube": [
        "CREATE INDEX ON {table} (grain)",
        "CREATE INDEX ON {table} (grain, machine_id)",
    ],
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--gold-root", default=DEFAULT_GOLD_ROOT, help="default: %(default)s")
    parser.add_argument("--jdbc-url", default=os.environ.get("CLOUDOPT_DB_URL", "jdbc:postgresql://postgres:5432/cloudopt"))
    parser.add_argument("--user", default=os.environ.get("CLOUDOPT_DB_USER", "cloudopt"))
    parser.add_argument("--tables", default=",".join(TABLES), help="comma-separated subset of %(default)s")
    parser.add_argument("--report", type=Path, default=PROJECT_ROOT / "reports/validation/04b_gold_postgres.json")
    return parser.parse_args()


class Postgres:
    """A plain JDBC connection through Spark's JVM, for the DDL Spark's writer cannot run."""

    def __init__(self, spark, url: str, user: str, password: str) -> None:
        jvm = spark.sparkContext._jvm
        try:
            jvm.java.lang.Class.forName("org.postgresql.Driver")
        except Exception as error:  # py4j wraps ClassNotFoundException
            raise SystemExit(
                "PostgreSQL JDBC driver missing from the Spark image. Rebuild it: docker compose build notebook"
            ) from error
        properties = jvm.java.util.Properties()
        properties.setProperty("user", user)
        properties.setProperty("password", password)
        self.connection = jvm.java.sql.DriverManager.getConnection(url, properties)

    def execute(self, *statements: str) -> None:
        """Run the statements in one transaction."""
        self.connection.setAutoCommit(False)
        statement = self.connection.createStatement()
        try:
            for sql in statements:
                statement.execute(sql)
            self.connection.commit()
        except Exception:
            self.connection.rollback()
            raise
        finally:
            statement.close()
            self.connection.setAutoCommit(True)

    def count(self, table: str) -> int:
        statement = self.connection.createStatement()
        try:
            result = statement.executeQuery(f"SELECT count(*) FROM {table}")
            result.next()
            return int(result.getLong(1))
        finally:
            statement.close()

    def close(self) -> None:
        self.connection.close()


def main() -> int:
    args = parse_args()
    password = os.environ.get("CLOUDOPT_DB_PASSWORD")
    if not password:
        raise SystemExit("CLOUDOPT_DB_PASSWORD is not set (docker compose up -d notebook sets it from .env)")
    tables = [name.strip() for name in args.tables.split(",") if name.strip()]
    unknown = sorted(set(tables) - set(TABLES))
    if unknown:
        raise SystemExit(f"Unknown tables {unknown}; expected a subset of {list(TABLES)}")
    gold_root = args.gold_root.rstrip("/")

    spark = build_spark_session("cloudopt-load-gold-postgres")
    spark.sparkContext.setLogLevel("WARN")
    postgres = Postgres(spark, args.jdbc_url, args.user, password)
    postgres.execute(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")

    report = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "jdbc_url": args.jdbc_url,
        "schema": SCHEMA,
        "tables": {},
    }
    errors = []
    for name in tables:
        source = f"{gold_root}/{name}"
        version = latest_delta_version(spark, source)
        df = read_delta(spark, source, version)
        delta_rows = df.count()
        final = f"{SCHEMA}.{name}"
        staging = f"{SCHEMA}.{name}__staging"
        print(f"[{name}] {source}@v{version}: {delta_rows:,} rows -> {final}", flush=True)
        (
            df.repartition(2)
            .write.format("jdbc")
            .mode("overwrite")
            .option("url", args.jdbc_url)
            .option("dbtable", staging)
            .option("user", args.user)
            .option("password", password)
            .option("driver", "org.postgresql.Driver")
            .option("batchsize", 10_000)
            .option("reWriteBatchedInserts", "true")
            .save()
        )
        postgres.execute(
            f"DROP TABLE IF EXISTS {final}",
            f"ALTER TABLE {staging} RENAME TO {name}",
            *(sql.format(table=final) for sql in TABLES[name]),
            f"COMMENT ON TABLE {final} IS 'CloudOpt Gold, from {source} Delta v{version}'",
        )
        postgres.execute(f"ANALYZE {final}")
        postgres_rows = postgres.count(final)
        if postgres_rows != delta_rows:
            errors.append(f"{final}: {postgres_rows:,} rows in PostgreSQL, {delta_rows:,} in Delta")
        report["tables"][name] = {
            "source": source,
            "source_delta_version": version,
            "delta_rows": delta_rows,
            "postgres_table": final,
            "postgres_rows": postgres_rows,
        }
        print(f"[{name}] PostgreSQL {final}: {postgres_rows:,} rows", flush=True)

    postgres.close()
    report["checks"] = {"passed": not errors, "errors": errors}
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
    print(json.dumps(report, indent=2, ensure_ascii=False))
    spark.stop()
    if errors:
        print("Load FAILED:\n  " + "\n  ".join(errors), file=sys.stderr)
        return 1
    print("OK: Gold analytics tables loaded into PostgreSQL")
    return 0


if __name__ == "__main__":
    sys.exit(main())
