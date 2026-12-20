"""Gold layer: analytics tables and the ML feature table, built from Silver.

Three tables, all from real Silver values, with no imputation:

- ``fact_usage_hourly``: one row per machine and trace hour. Averages, maxima and
  95th percentiles of CPU, memory and disk, overload rates and the share of valid
  measures. The aggregates ignore NULLs (a NULL disk value is not counted as 0).
- ``usage_cube``: the same metrics at several grains (all, failure domain, hour of
  day, failure domain x hour, trace day, machine, machine x hour of day). The
  percentiles are computed from the raw rows of each group, never from hourly
  percentiles.
- ``overload_features``: every Silver row is kept, with its NULLs and indicator
  flags, the 30-minute history features, the 5-minute CPU-overload target and the
  temporal split. Rows whose history or future window is too sparse are flagged
  (``is_model_eligible``), not removed: the ML pipeline filters and imputes later,
  fitted on train only.

Every function here is a pure DataFrame transformation; the pipeline
(``src/pipelines/04_build_gold.py``) decides how to batch them so that Spark fits in
2 GB: one trace day at a time for the hourly fact and the features, one machine batch
at a time for the machine grains of the cube.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window, functions as F

TRACE_DAY_SECONDS = 86_400
HOUR_SECONDS = 3_600
SAMPLING_SECONDS = 10
EXPECTED_MEASURES_PER_HOUR = HOUR_SECONDS // SAMPLING_SECONDS

OVERLOAD_THRESHOLD = 80
HISTORY_SECONDS = 30 * 60
FUTURE_SECONDS = 5 * 60
MIN_HISTORY_COVERAGE = 0.90
MIN_FUTURE_COVERAGE = 0.90
# The 95th percentile is exact (nearest rank: the value at rank ceil(0.95 n) of the
# sorted non-NULL values). It is read from a histogram, value -> count, instead of
# percentile_approx: percentile_approx keeps one buffer object per group on the JVM
# heap and ran out of memory with Spark's 2 GB. A histogram is a plain aggregate,
# which Spark spills to disk, and it is small here: CPU, memory and disk are whole
# percentages, so a group has at most 101 distinct values per metric.
PERCENTILE_NUMERATOR, PERCENTILE_DENOMINATOR = 95, 100
PERCENTILE_METRICS = ("cpu", "mem", "disk")

SPLIT_DAYS = {"train": range(0, 6), "validation": range(6, 7), "test": range(7, 8)}

# Grain name -> grouping columns. The other dimension columns are NULL at that grain.
CUBE_GRAINS: dict[str, list[str]] = {
    "all": [],
    "failure_domain_1": ["failure_domain_1"],
    "hour_of_day": ["hour_of_day"],
    "failure_domain_1_hour": ["failure_domain_1", "hour_of_day"],
    "trace_day": ["trace_day"],
    "machine": ["machine_id", "failure_domain_1", "failure_domain_2"],
    "machine_hour": ["machine_id", "failure_domain_1", "failure_domain_2", "hour_of_day"],
}
MACHINE_GRAINS = [grain for grain, columns in CUBE_GRAINS.items() if "machine_id" in columns]
GLOBAL_GRAINS = [grain for grain in CUBE_GRAINS if grain not in MACHINE_GRAINS]
CUBE_DIMENSIONS = [
    ("machine_id", "string"),
    ("failure_domain_1", "bigint"),
    ("failure_domain_2", "string"),
    ("hour_of_day", "int"),
    ("trace_day", "int"),
]

META_COLUMNS = [
    "machine_id",
    "failure_domain_1",
    "failure_domain_2",
    "cpu_num",
    "mem_size",
    "status",
    "meta_event_count",
]

SILVER_USAGE_COLUMNS = [
    "machine_id",
    "event_time_s",
    "trace_day",
    "cpu_util_percent",
    "mem_util_percent",
    "mem_gps",
    "mkpi",
    "net_in",
    "net_out",
    "disk_io_percent",
    "disk_io_was_invalid",
    "mem_gps_is_missing",
    "mkpi_is_missing",
    "gap_seconds",
    "is_regular_interval",
    "continuity_break",
    "continuity_segment_id",
]


def require_columns(df: DataFrame, columns: list[str], what: str) -> None:
    missing = [name for name in columns if name not in df.columns]
    if missing:
        raise ValueError(f"{what} columns missing: {missing}")


def machine_dimension(meta: DataFrame) -> DataFrame:
    """The machine attributes Gold joins on usage (4 034 rows: always broadcast)."""
    require_columns(meta, META_COLUMNS, "Silver machine_meta")
    return meta.select(*META_COLUMNS)


def with_time_dimensions(usage: DataFrame) -> DataFrame:
    """Add the trace hour (absolute) and the hour of day (0-23)."""
    hour_index = F.floor(F.col("event_time_s") / HOUR_SECONDS)
    return (
        usage
        .withColumn("hour_start_s", (hour_index * HOUR_SECONDS).cast("long"))
        .withColumn("hour_of_day", F.floor((F.col("event_time_s") % TRACE_DAY_SECONDS) / HOUR_SECONDS).cast("int"))
    )


def _rate_pct(condition: Column) -> Column:
    """Share of rows where ``condition`` holds, in %. NULL conditions count as false."""
    return 100 * F.avg(F.coalesce(condition, F.lit(False)).cast("double"))


def usage_metrics() -> list[Column]:
    """The metrics shared by the hourly fact and every cube grain.

    ``avg``, ``max`` and ``count(col)`` skip NULLs, so a NULL disk value (invalid in
    Bronze) never pulls an average down. The percentiles come from ``p95_by_group``,
    which skips NULLs too.
    """
    cpu = F.col("cpu_util_percent").cast("double")
    mem = F.col("mem_util_percent").cast("double")
    disk = F.col("disk_io_percent")
    all_present = cpu.isNotNull() & mem.isNotNull() & disk.isNotNull()
    return [
        F.count(F.lit(1)).alias("measure_count"),
        F.avg(cpu).alias("cpu_avg"),
        F.max(cpu).alias("cpu_max"),
        F.avg(mem).alias("mem_avg"),
        F.max(mem).alias("mem_max"),
        F.avg(disk).alias("disk_avg"),
        F.max(disk).alias("disk_max"),
        F.count(disk).alias("disk_valid_count"),
        F.avg("net_in").alias("net_in_avg"),
        F.avg("net_out").alias("net_out_avg"),
        F.sum((cpu >= OVERLOAD_THRESHOLD).cast("long")).alias("cpu_overload_count"),
        _rate_pct(cpu >= OVERLOAD_THRESHOLD).alias("cpu_overload_rate_pct"),
        _rate_pct(mem >= OVERLOAD_THRESHOLD).alias("mem_overload_rate_pct"),
        _rate_pct(all_present).alias("valid_measure_pct"),
        _rate_pct(disk.isNotNull()).alias("disk_valid_pct"),
    ]


METRIC_COLUMNS = [
    "measure_count",
    "cpu_avg", "cpu_max", "cpu_p95",
    "mem_avg", "mem_max", "mem_p95",
    "disk_avg", "disk_max", "disk_p95",
    "disk_valid_count", "disk_valid_pct", "valid_measure_pct",
    "net_in_avg", "net_out_avg",
    "cpu_overload_count", "cpu_overload_rate_pct", "mem_overload_rate_pct",
]


def _metric_values() -> dict[str, Column]:
    return {
        "cpu": F.col("cpu_util_percent").cast("double"),
        "mem": F.col("mem_util_percent").cast("double"),
        "disk": F.col("disk_io_percent").cast("double"),
    }


def p95_by_group(df: DataFrame, keys: list[str]) -> DataFrame:
    """Exact 95th percentiles of CPU, memory and disk per group, NULLs skipped.

    One pass builds the histogram (group, metric, value) -> count; a window over that
    small table finds, per group and metric, the smallest value whose cumulative
    count reaches ceil(0.95 n). Columns: ``keys``, ``cpu_p95``, ``mem_p95``, ``disk_p95``.
    """
    pairs = [F.struct(F.lit(name).alias("metric"), value.alias("value")) for name, value in _metric_values().items()]
    histogram = (
        df.select(*keys, F.explode(F.array(*pairs)).alias("_m"))
        .select(*keys, F.col("_m.metric").alias("metric"), F.col("_m.value").alias("value"))
        .filter(F.col("value").isNotNull())
        .groupBy(*keys, "metric", "value")
        .agg(F.count(F.lit(1)).alias("n"))
    )
    group = Window.partitionBy(*keys, "metric")
    cumulative = group.orderBy("value").rowsBetween(Window.unboundedPreceding, Window.currentRow)
    rank = (F.col("total") * PERCENTILE_NUMERATOR + (PERCENTILE_DENOMINATOR - 1)) / PERCENTILE_DENOMINATOR
    reached = (
        histogram
        .withColumn("cumulative", F.sum("n").over(cumulative))
        .withColumn("total", F.sum("n").over(group))
        .filter(F.col("cumulative") >= F.floor(rank))
    )
    return (
        reached.groupBy(*keys)
        .pivot("metric", list(PERCENTILE_METRICS))
        .agg(F.min("value"))
        .select(*keys, *(F.col(name).alias(f"{name}_p95") for name in PERCENTILE_METRICS))
    )


def _with_p95(aggregated: DataFrame, source: DataFrame, keys: list[str]) -> DataFrame:
    """Join the percentiles on the group keys (NULL keys match NULL keys)."""
    percentiles = p95_by_group(source, keys)
    if not keys:
        return aggregated.crossJoin(percentiles)
    renamed = percentiles.select(*(F.col(k).alias(f"_p_{k}") for k in keys), "cpu_p95", "mem_p95", "disk_p95")
    condition = [aggregated[k].eqNullSafe(renamed[f"_p_{k}"]) for k in keys]
    return aggregated.join(renamed, condition, "left").drop(*(f"_p_{k}" for k in keys))


def build_fact_usage_hourly(usage: DataFrame, meta: DataFrame) -> DataFrame:
    """One row per machine and trace hour, with the failure domains of the machine.

    ``hour_ts`` is the hour as a timestamp for Grafana. The trace only has relative
    times, so it counts from 1970-01-01 00:00 UTC (trace second 0); it is not a real
    calendar date.
    """
    require_columns(usage, SILVER_USAGE_COLUMNS, "Silver machine_usage")
    keys = ["machine_id", "trace_day", "hour_of_day", "hour_start_s"]
    timed = with_time_dimensions(usage)
    hourly = _with_p95(
        timed.groupBy(*keys).agg(
            *usage_metrics(), F.sum(F.col("continuity_break").cast("long")).alias("continuity_break_count")
        ),
        timed,
        keys,
    )
    return (
        hourly
        .join(F.broadcast(machine_dimension(meta).select("machine_id", "failure_domain_1", "failure_domain_2")),
              "machine_id", "left")
        .withColumn("hour_ts", F.timestamp_seconds("hour_start_s"))
        .withColumn("expected_measure_count", F.lit(EXPECTED_MEASURES_PER_HOUR))
        .withColumn("coverage_pct", 100 * F.col("measure_count") / F.lit(EXPECTED_MEASURES_PER_HOUR))
        .select(
            "machine_id", "trace_day", "hour_of_day", "hour_start_s", "hour_ts",
            "failure_domain_1", "failure_domain_2",
            "expected_measure_count", "coverage_pct",
            *METRIC_COLUMNS,
            "continuity_break_count",
        )
    )


def build_usage_cube(usage: DataFrame, meta: DataFrame, grain: str) -> DataFrame:
    """The metrics at one grain, from the raw Silver rows of each group.

    All grains share one schema: ``grain``, the dimension columns (NULL when the
    grain rolls them up), ``machine_count`` and the metrics.
    """
    if grain not in CUBE_GRAINS:
        raise ValueError(f"Unknown cube grain {grain!r}; expected one of {list(CUBE_GRAINS)}")
    require_columns(usage, SILVER_USAGE_COLUMNS, "Silver machine_usage")
    keys = CUBE_GRAINS[grain]
    enriched = with_time_dimensions(usage).join(
        F.broadcast(machine_dimension(meta).select("machine_id", "failure_domain_1", "failure_domain_2")),
        "machine_id",
        "left",
    )
    machine_count = F.lit(1).cast("long") if "machine_id" in keys else F.countDistinct("machine_id")
    aggregated = _with_p95(
        enriched.groupBy(*keys).agg(machine_count.alias("machine_count"), *usage_metrics()),
        enriched,
        keys,
    )
    dimensions = [
        (F.col(name) if name in keys else F.lit(None)).cast(dtype).alias(name)
        for name, dtype in CUBE_DIMENSIONS
    ]
    return aggregated.select(F.lit(grain).alias("grain"), *dimensions, "machine_count", *METRIC_COLUMNS)


def split_column(day: Column) -> Column:
    """train for days 0-5, validation for day 6, test for day 7, excluded otherwise."""
    expression = None
    for name, days in SPLIT_DAYS.items():
        condition = day.isin(*days)
        expression = F.when(condition, name) if expression is None else expression.when(condition, name)
    return expression.otherwise(F.lit("excluded"))


def feature_input_window(usage: DataFrame, trace_day: int) -> DataFrame:
    """Silver rows needed to compute the features of one trace day.

    The windows look 30 minutes back and 5 minutes ahead, so the edges of the
    neighbouring days are read too; ``build_overload_features`` is then filtered on
    ``trace_day``. The result equals one pass over the whole table.
    """
    start = trace_day * TRACE_DAY_SECONDS - HISTORY_SECONDS
    end = (trace_day + 1) * TRACE_DAY_SECONDS + FUTURE_SECONDS
    return usage.filter(
        F.col("trace_day").between(trace_day - 1, trace_day + 1)
        & F.col("event_time_s").between(start, end)
    )


def _exact_lag(column: str, rows: int, seconds: int, window: Window) -> Column:
    """Value ``rows`` rows back, kept only if it is exactly ``seconds`` earlier."""
    lag_time = F.lag("event_time_s", rows).over(window)
    return F.when(F.col("event_time_s") - lag_time == seconds, F.lag(column, rows).over(window))


def build_overload_features(usage: DataFrame, meta: DataFrame) -> DataFrame:
    """Temporal features, the 5-minute CPU-overload target and the split, for every row.

    The windows are per machine and continuity segment, ordered by time, and look at
    the past only, except the target (``will_cpu_overload_next_5m``) and the two
    ``future_*`` columns, which the ML configuration forbids as features. NULLs are
    kept: a NULL disk value stays NULL, and the window aggregates skip it.
    """
    require_columns(usage, SILVER_USAGE_COLUMNS, "Silver machine_usage")
    base = Window.partitionBy("machine_id", "continuity_segment_id").orderBy("event_time_s")
    last = {seconds: base.rangeBetween(-seconds, 0) for seconds in (60, 300, 600, HISTORY_SECONDS)}
    future = base.rangeBetween(SAMPLING_SECONDS, FUTURE_SECONDS)
    meta_dim = machine_dimension(meta).withColumn("_meta_found", F.lit(True))

    history_count = F.count(F.lit(1)).over(last[HISTORY_SECONDS])
    future_count = F.count(F.lit(1)).over(future)
    future_cpu_max = F.max("cpu_util_percent").over(future)

    features = (
        usage.select(*SILVER_USAGE_COLUMNS)
        .withColumn("cpu_lag_10s", _exact_lag("cpu_util_percent", 1, 10, base))
        .withColumn("cpu_lag_1m", _exact_lag("cpu_util_percent", 6, 60, base))
        .withColumn("cpu_lag_5m", _exact_lag("cpu_util_percent", 30, 300, base))
        .withColumn("cpu_delta_5m", F.col("cpu_util_percent") - F.col("cpu_lag_5m"))
        .withColumn("cpu_mean_1m", F.avg("cpu_util_percent").over(last[60]))
        .withColumn("cpu_mean_5m", F.avg("cpu_util_percent").over(last[300]))
        .withColumn("cpu_max_5m", F.max("cpu_util_percent").over(last[300]))
        .withColumn("cpu_stddev_5m", F.stddev_pop("cpu_util_percent").over(last[300]))
        .withColumn("cpu_mean_10m", F.avg("cpu_util_percent").over(last[600]))
        .withColumn("cpu_max_10m", F.max("cpu_util_percent").over(last[600]))
        .withColumn("cpu_mean_30m", F.avg("cpu_util_percent").over(last[HISTORY_SECONDS]))
        .withColumn("cpu_max_30m", F.max("cpu_util_percent").over(last[HISTORY_SECONDS]))
        .withColumn("cpu_stddev_30m", F.stddev_pop("cpu_util_percent").over(last[HISTORY_SECONDS]))
        .withColumn("mem_mean_5m", F.avg("mem_util_percent").over(last[300]))
        .withColumn("mem_max_5m", F.max("mem_util_percent").over(last[300]))
        .withColumn("mem_mean_30m", F.avg("mem_util_percent").over(last[HISTORY_SECONDS]))
        .withColumn("net_in_mean_5m", F.avg("net_in").over(last[300]))
        .withColumn("net_out_mean_5m", F.avg("net_out").over(last[300]))
        .withColumn("net_in_max_5m", F.max("net_in").over(last[300]))
        .withColumn("net_out_max_5m", F.max("net_out").over(last[300]))
        .withColumn("disk_io_mean_5m", F.avg("disk_io_percent").over(last[300]))
        .withColumn("disk_valid_observation_count_5m", F.count("disk_io_percent").over(last[300]))
        .withColumn("history_observation_count_30m", history_count)
        .withColumn("history_coverage_rate", history_count / F.lit(HISTORY_SECONDS // SAMPLING_SECONDS + 1))
        .withColumn("future_observation_count_5m", future_count)
        .withColumn("future_coverage_rate", future_count / F.lit(FUTURE_SECONDS // SAMPLING_SECONDS))
        # NULL when no measure follows in the segment: the target is unknown, not 0.
        .withColumn("will_cpu_overload_next_5m", (future_cpu_max >= OVERLOAD_THRESHOLD).cast("int"))
        .withColumn("dataset_split", split_column(F.col("trace_day")))
        .join(F.broadcast(meta_dim), "machine_id", "left")
        .withColumn("meta_is_missing", F.col("_meta_found").isNull())
        .drop("_meta_found")
        .withColumn("has_sufficient_history", F.col("history_coverage_rate") >= MIN_HISTORY_COVERAGE)
        .withColumn("has_sufficient_future", F.col("future_coverage_rate") >= MIN_FUTURE_COVERAGE)
        .withColumn(
            "is_model_eligible",
            F.col("has_sufficient_history")
            & F.col("has_sufficient_future")
            & F.col("will_cpu_overload_next_5m").isNotNull()
            & ~F.col("meta_is_missing")
            & (F.col("dataset_split") != "excluded"),
        )
    )
    return features


def overload_features_for_day(usage: DataFrame, meta: DataFrame, trace_day: int) -> DataFrame:
    """Features of one trace day, computed with the neighbouring edges as context."""
    return build_overload_features(feature_input_window(usage, trace_day), meta).filter(
        F.col("trace_day") == trace_day
    )
