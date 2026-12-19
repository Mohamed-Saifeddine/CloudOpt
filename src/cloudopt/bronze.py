"""Bronze layer: the raw Alibaba CSV files stored in Delta, unchanged, plus ingestion metadata.

Bronze keeps every row of the source, including malformed ones. Nothing is filtered,
deduplicated or corrected here: that is Silver's job, after the quality checks.

Each Bronze table has the official columns of the trace (``cloudopt.schemas``) and:

- ``_corrupt_record``: the raw line when Spark could not parse it with the schema
  (wrong number of fields, text in a numeric field), otherwise NULL;
- ``_ingested_at``: UTC time of the ingestion run (the same value for every row of a run);
- ``_source``: ``alibaba_cluster_trace_v2018/<table>``;
- ``_source_file``: full path of the CSV file the row was read from;
- ``_ingest_run_id``: identifier of the ingestion run, also stored in the Delta commit.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

from cloudopt.schemas import MACHINE_META_SCHEMA, MACHINE_USAGE_SCHEMA

SOURCE_SYSTEM = "alibaba_cluster_trace_v2018"
CORRUPT_RECORD_COLUMN = "_corrupt_record"
METADATA_COLUMNS = ("_ingested_at", "_source", "_source_file", "_ingest_run_id")


@dataclass(frozen=True)
class BronzeTable:
    name: str
    file_name: str
    schema: StructType

    @property
    def source(self) -> str:
        return f"{SOURCE_SYSTEM}/{self.name}"


BRONZE_TABLES: dict[str, BronzeTable] = {
    "machine_meta": BronzeTable("machine_meta", "machine_meta.csv", MACHINE_META_SCHEMA),
    "machine_usage": BronzeTable("machine_usage", "machine_usage.csv", MACHINE_USAGE_SCHEMA),
}


def with_corrupt_record_column(schema: StructType) -> StructType:
    """Return the schema plus a string column that receives unparseable lines."""
    return StructType([*schema.fields, StructField(CORRUPT_RECORD_COLUMN, StringType(), True)])


def read_raw_csv(spark: SparkSession, path: str, schema: StructType) -> DataFrame:
    """Read a headerless trace CSV without dropping any line.

    PERMISSIVE mode keeps malformed lines: the fields that cannot be parsed become NULL
    and the whole line is kept in ``_corrupt_record``.
    """
    return (
        spark.read.schema(with_corrupt_record_column(schema))
        .option("header", "false")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", CORRUPT_RECORD_COLUMN)
        .csv(path)
    )


def add_ingestion_metadata(
    df: DataFrame,
    table: BronzeTable,
    run_id: str,
    ingested_at: datetime,
) -> DataFrame:
    """Append the Bronze lineage columns. The rows themselves are not changed."""
    return (
        df.withColumn("_ingested_at", F.lit(ingested_at).cast(TimestampType()))
        .withColumn("_source", F.lit(table.source))
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingest_run_id", F.lit(run_id))
    )


def build_bronze_frame(
    spark: SparkSession,
    path: str,
    table: BronzeTable,
    run_id: str,
    ingested_at: datetime,
) -> DataFrame:
    return add_ingestion_metadata(read_raw_csv(spark, path, table.schema), table, run_id, ingested_at)


def write_delta(df: DataFrame, target: str, mode: str, run_id: str) -> None:
    """Write a Bronze table. Overwrite keeps the previous versions in the Delta history."""
    (
        df.write.format("delta")
        .mode(mode)
        .option("userMetadata", f"bronze_ingest run_id={run_id}")
        .save(target)
    )


def summarize_delta_table(spark: SparkSession, target: str) -> dict[str, object]:
    """Read the written table back and return the figures for the ingestion report."""
    table = spark.read.format("delta").load(target)
    stats = table.agg(
        F.count(F.lit(1)).alias("rows"),
        F.sum(F.col(CORRUPT_RECORD_COLUMN).isNotNull().cast("long")).alias("corrupt_rows"),
        F.sum(F.col("machine_id").isNull().cast("long")).alias("null_machine_id_rows"),
        F.countDistinct("_source_file").alias("source_files"),
    ).first()
    last_commit = spark.sql(f"DESCRIBE HISTORY delta.`{target}` LIMIT 1").first()
    return {
        "rows": int(stats["rows"]),
        "corrupt_rows": int(stats["corrupt_rows"] or 0),
        "null_machine_id_rows": int(stats["null_machine_id_rows"] or 0),
        "source_files": int(stats["source_files"]),
        "delta_version": int(last_commit["version"]),
        "delta_operation": last_commit["operation"],
        "columns": table.columns,
    }
