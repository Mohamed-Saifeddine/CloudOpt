"""Silver layer: cleaned and enriched machine data, built from the Bronze Delta tables.

The cleaning rules are the ones validated during the exploration (``03_build_silver.py``
before the move to Delta). They are unchanged:

- ``machine_meta``: one stable row per machine (the attributes never vary for a machine);
- ``machine_usage``: rows without ``machine_id`` or time stamp, or with CPU or memory
  outside 0-100 (NULL included), are removed; a disk value outside 0-100 is set to NULL
  and flagged, never removed; time continuity columns are added.

Silver does not run the quality checks: the Great Expectations layer
(``cloudopt.quality``) reads Silver afterwards, without changing any row.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession, Window, functions as F

from cloudopt.schemas import MACHINE_META_SCHEMA, MACHINE_USAGE_SCHEMA

TRACE_DAY_SECONDS = 86_400
REGULAR_INTERVAL_SECONDS = 10
CONTINUITY_BREAK_SECONDS = 30
USAGE_PARTITIONS = 96

META_SOURCE_COLUMNS = [field.name for field in MACHINE_META_SCHEMA.fields]
USAGE_SOURCE_COLUMNS = [field.name for field in MACHINE_USAGE_SCHEMA.fields]


def bronze_source_columns(df: DataFrame, columns: list[str]) -> DataFrame:
    """Keep the official trace columns; the Bronze lineage columns stay in Bronze."""
    missing = [name for name in columns if name not in df.columns]
    if missing:
        raise ValueError(f"Bronze columns missing: {missing}")
    return df.select(*columns)


def build_meta_silver(meta_bronze: DataFrame) -> DataFrame:
    """Collapse the machine_meta event log to one dimension row per machine."""
    return (
        bronze_source_columns(meta_bronze, META_SOURCE_COLUMNS)
        .filter(F.col("machine_id").isNotNull())
        .groupBy("machine_id")
        .agg(
            F.min("time_stamp").alias("meta_first_seen_s"),
            F.max("time_stamp").alias("meta_last_seen_s"),
            F.count("*").alias("meta_event_count"),
            F.first("failure_domain_1", ignorenulls=True).alias("failure_domain_1"),
            F.first("failure_domain_2", ignorenulls=True).alias("failure_domain_2"),
            F.first("cpu_num", ignorenulls=True).alias("cpu_num"),
            F.first("mem_size", ignorenulls=True).alias("mem_size"),
            F.first("status", ignorenulls=True).alias("status"),
        )
        .fillna({"failure_domain_2": "unknown"})
    )


def _event_time() -> Column:
    return F.col("time_stamp").cast("long")


def _usage_removal_reasons() -> list[tuple[str, Column]]:
    """The usage filters, in the order Silver applies them.

    Each condition is true when the filter removes the row. ``between`` returns NULL
    for a NULL value, so a NULL CPU or memory is removed, as before.
    """
    return [
        ("null_machine_id", F.col("machine_id").isNull()),
        ("null_time_stamp", _event_time().isNull()),
        ("cpu_outside_0_100_or_null", ~F.coalesce(F.col("cpu_util_percent").between(0, 100), F.lit(False))),
        ("mem_outside_0_100_or_null", ~F.coalesce(F.col("mem_util_percent").between(0, 100), F.lit(False))),
    ]


def build_usage_silver(usage_bronze: DataFrame) -> DataFrame:
    """Clean machine_usage and add the time-quality columns."""
    invalid_disk = (F.col("disk_io_percent") < 0) | (F.col("disk_io_percent") > 100)
    machine_time_window = Window.partitionBy("machine_id").orderBy("event_time_s")
    cumulative_window = machine_time_window.rowsBetween(Window.unboundedPreceding, 0)

    return (
        bronze_source_columns(usage_bronze, USAGE_SOURCE_COLUMNS)
        .withColumn("event_time_s", _event_time())
        .filter(F.col("machine_id").isNotNull())
        .filter(F.col("event_time_s").isNotNull())
        .filter(F.col("cpu_util_percent").between(0, 100))
        .filter(F.col("mem_util_percent").between(0, 100))
        .withColumn("disk_io_was_invalid", invalid_disk)
        .withColumn(
            "disk_io_percent",
            F.when(invalid_disk, F.lit(None).cast("double")).otherwise(F.col("disk_io_percent")),
        )
        .withColumn("mem_gps_is_missing", F.col("mem_gps").isNull())
        .withColumn("mkpi_is_missing", F.col("mkpi").isNull())
        .withColumn("trace_day", F.floor(F.col("event_time_s") / TRACE_DAY_SECONDS).cast("int"))
        .withColumn("previous_event_time_s", F.lag("event_time_s").over(machine_time_window))
        .withColumn("gap_seconds", F.col("event_time_s") - F.col("previous_event_time_s"))
        .withColumn(
            "is_regular_interval",
            F.col("previous_event_time_s").isNull() | (F.col("gap_seconds") == REGULAR_INTERVAL_SECONDS),
        )
        .withColumn(
            "continuity_break",
            F.col("previous_event_time_s").isNull()
            | (F.col("gap_seconds") > CONTINUITY_BREAK_SECONDS)
            | (F.col("gap_seconds") <= 0),
        )
        .withColumn(
            "continuity_segment_id",
            F.sum(F.col("continuity_break").cast("long")).over(cumulative_window),
        )
        .drop("time_stamp", "previous_event_time_s")
    )


def usage_removal_counts(usage_bronze: DataFrame) -> dict[str, int]:
    """Count the Bronze rows and the rows each Silver filter removes, in one pass.

    A row is counted under the first filter that removes it, so the counts add up:
    ``bronze_rows - sum(removed) == silver rows``.
    """
    aggregations = [F.count(F.lit(1)).alias("bronze_rows")]
    already_removed: Column = F.lit(False)
    for name, removes in _usage_removal_reasons():
        aggregations.append(F.sum((~already_removed & removes).cast("long")).alias(f"removed_{name}"))
        already_removed = already_removed | removes
    aggregations.append(
        F.sum((~already_removed & ((F.col("disk_io_percent") < 0) | (F.col("disk_io_percent") > 100))).cast("long"))
        .alias("disk_set_to_null")
    )
    row = usage_bronze.agg(*aggregations).first().asDict()
    return {key: int(value or 0) for key, value in row.items()}


def latest_delta_version(spark: SparkSession, path: str) -> int:
    return int(spark.sql(f"DESCRIBE HISTORY delta.`{path}` LIMIT 1").first()["version"])


def read_delta(spark: SparkSession, path: str, version: int | None = None) -> DataFrame:
    reader = spark.read.format("delta")
    if version is not None:
        reader = reader.option("versionAsOf", version)
    return reader.load(path)


def machine_batch(df: DataFrame, batch: int, batches: int) -> DataFrame:
    """Rows of one machine batch: ``pmod(hash(machine_id), batches) == batch``.

    The time windows are computed per machine, so building Silver batch by batch
    gives exactly the same rows as one pass over all machines, with a fraction of
    the memory. Every machine falls in exactly one batch.
    """
    if batches <= 1:
        return df
    return df.filter(F.pmod(F.hash("machine_id"), F.lit(batches)) == batch)


def write_delta(
    df: DataFrame,
    target: str,
    user_metadata: str,
    partition_by: list[str] | None = None,
    mode: str = "overwrite",
) -> None:
    """Write a Silver table. ``overwrite`` replaces it, and Delta keeps the previous versions."""
    writer = df.write.format("delta").mode(mode).option("userMetadata", user_metadata)
    if mode == "overwrite":
        writer = writer.option("overwriteSchema", "true")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(target)
