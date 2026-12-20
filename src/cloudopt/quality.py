"""Data-quality layer: Great Expectations checks between Silver and Gold.

This layer only reads. It never filters, fixes or rewrites a row: Silver has already
done the cleaning, and losing data here would hide problems instead of showing them.

Each expectation has a severity:

- ``critical``: a rule Gold relies on. One failure stops the pipeline (exit code 1).
- ``warning``: reported in the Data Docs and the JSON report, the pipeline goes on.

The critical rules are written below. The warnings are derived from the data contracts
in ``contracts/`` (types aside): every non-nullable column, every minimum, maximum and
allowed list that is not already a critical rule. The Bronze suites are warnings only:
they describe the raw data and never block anything.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

os.environ.setdefault("GX_ANALYTICS_ENABLED", "False")

import great_expectations as gx  # noqa: E402
import great_expectations.expectations as gxe  # noqa: E402
import yaml  # noqa: E402
from great_expectations.checkpoint import UpdateDataDocsAction  # noqa: E402
from great_expectations.core.result_format import ResultFormat  # noqa: E402
from great_expectations.expectations.metadata_types import FailureSeverity  # noqa: E402
from pyspark.sql import Column, DataFrame, functions as F  # noqa: E402

from cloudopt.bronze import BRONZE_TABLES, CORRUPT_RECORD_COLUMN, METADATA_COLUMNS  # noqa: E402

TRACE_START_S = 0
TRACE_END_S = 691_200  # 8 days of trace
DATA_SOURCE_NAME = "cloudopt_spark"
BATCH_DEFINITION_NAME = "whole_table"
CRITICAL = FailureSeverity.CRITICAL
WARNING = FailureSeverity.WARNING


@dataclass(frozen=True)
class TableCheck:
    """One table to validate: its Spark DataFrame and the expectations to run on it."""

    suite_name: str
    expectations: list[gxe.Expectation]


def load_contract(contracts_dir: Path, name: str) -> dict[str, Any]:
    return yaml.safe_load((contracts_dir / f"{name}.yaml").read_text())


def _key(expectation: gxe.Expectation) -> tuple[str, str]:
    """Identify an expectation by its type and column, to avoid duplicates."""
    column = getattr(expectation, "column", None) or ",".join(getattr(expectation, "column_list", None) or [])
    return expectation.expectation_type, column


def contract_expectations(contract: dict[str, Any], severity: FailureSeverity) -> list[gxe.Expectation]:
    """Translate a data contract into expectations (column set, key, nulls, ranges, allowed values)."""
    columns: dict[str, dict[str, Any]] = contract["columns"]
    expectations: list[gxe.Expectation] = [
        gxe.ExpectTableColumnsToMatchSet(column_set=list(columns), exact_match=True, severity=severity),
    ]
    key = contract.get("primary_key") or []
    if len(key) == 1:
        expectations.append(gxe.ExpectColumnValuesToBeUnique(column=key[0], severity=severity))
    elif key:
        expectations.append(gxe.ExpectCompoundColumnsToBeUnique(column_list=key, severity=severity))
    for name, spec in columns.items():
        if spec.get("nullable") is False:
            expectations.append(gxe.ExpectColumnValuesToNotBeNull(column=name, severity=severity))
        if "minimum" in spec or "maximum" in spec:
            expectations.append(
                gxe.ExpectColumnValuesToBeBetween(
                    column=name, min_value=spec.get("minimum"), max_value=spec.get("maximum"), severity=severity
                )
            )
        if "allowed" in spec:
            expectations.append(
                gxe.ExpectColumnValuesToBeInSet(column=name, value_set=list(spec["allowed"]), severity=severity)
            )
    return expectations


def merge_expectations(
    critical: list[gxe.Expectation], warnings: list[gxe.Expectation]
) -> list[gxe.Expectation]:
    """Critical rules first, then the contract warnings they do not already cover."""
    covered = {_key(expectation) for expectation in critical}
    return critical + [expectation for expectation in warnings if _key(expectation) not in covered]


def silver_usage_expectations(contract: dict[str, Any]) -> list[gxe.Expectation]:
    columns = list(contract["columns"])
    critical = [
        gxe.ExpectTableColumnsToMatchSet(column_set=columns, exact_match=True, severity=CRITICAL),
        gxe.ExpectTableRowCountToBeBetween(min_value=1, severity=CRITICAL),
        gxe.ExpectColumnValuesToNotBeNull(column="machine_id", severity=CRITICAL),
        gxe.ExpectColumnValuesToNotBeNull(column="event_time_s", severity=CRITICAL),
        gxe.ExpectColumnValuesToNotBeNull(column="cpu_util_percent", severity=CRITICAL),
        gxe.ExpectColumnValuesToNotBeNull(column="mem_util_percent", severity=CRITICAL),
        gxe.ExpectColumnValuesToBeBetween(column="cpu_util_percent", min_value=0, max_value=100, severity=CRITICAL),
        gxe.ExpectColumnValuesToBeBetween(column="mem_util_percent", min_value=0, max_value=100, severity=CRITICAL),
        # Silver sets the out-of-range disk values (-1, 101, ...) to NULL, so the
        # values that remain must be in 0-100. NULL values are not checked here.
        gxe.ExpectColumnValuesToBeBetween(column="disk_io_percent", min_value=0, max_value=100, severity=CRITICAL),
        gxe.ExpectCompoundColumnsToBeUnique(column_list=["machine_id", "event_time_s"], severity=CRITICAL),
        gxe.ExpectColumnValuesToBeBetween(
            column="event_time_s", min_value=TRACE_START_S, max_value=TRACE_END_S, severity=CRITICAL
        ),
    ]
    return merge_expectations(critical, contract_expectations(contract, WARNING))


# --------------------------------------------------------------------------- usage
# machine_usage has 247 M rows. Running GX directly on them kills the JVM in the
# notebook container (2 GB driver). Spark computes instead, in one aggregate per
# trace_day, the number of rows that break each rule. GX then validates that
# profile (one row per day) with "must be 0" expectations. The counts are exact:
# every row is read, only the computation moves to Spark.

@dataclass(frozen=True)
class UsageRule:
    metric: str
    description: str
    violation: Column
    severity: FailureSeverity


def _outside(column: str, low: float | None, high: float | None) -> Column:
    value = F.col(column)
    conditions = []
    if low is not None:
        conditions.append(value < low)
    if high is not None:
        conditions.append(value > high)
    condition = conditions[0]
    for extra in conditions[1:]:
        condition = condition | extra
    return condition  # NULL for a NULL value: not counted


def silver_usage_rules(contract: dict[str, Any]) -> list[UsageRule]:
    critical = [
        UsageRule("machine_id__null", "machine_id NULL", F.col("machine_id").isNull(), CRITICAL),
        UsageRule("event_time_s__null", "event_time_s NULL", F.col("event_time_s").isNull(), CRITICAL),
        UsageRule("cpu_util_percent__null", "cpu_util_percent NULL", F.col("cpu_util_percent").isNull(), CRITICAL),
        UsageRule("mem_util_percent__null", "mem_util_percent NULL", F.col("mem_util_percent").isNull(), CRITICAL),
        UsageRule("cpu_util_percent__outside_0_100", "cpu_util_percent hors de 0-100",
                  _outside("cpu_util_percent", 0, 100), CRITICAL),
        UsageRule("mem_util_percent__outside_0_100", "mem_util_percent hors de 0-100",
                  _outside("mem_util_percent", 0, 100), CRITICAL),
        # Silver sets the out-of-range disk values to NULL: the others must be in 0-100.
        UsageRule("disk_io_percent__outside_0_100", "disk_io_percent non NULL hors de 0-100",
                  _outside("disk_io_percent", 0, 100), CRITICAL),
        UsageRule("event_time_s__outside_trace", f"event_time_s hors de {TRACE_START_S}-{TRACE_END_S}",
                  _outside("event_time_s", TRACE_START_S, TRACE_END_S), CRITICAL),
    ]
    covered_nulls = {rule.metric for rule in critical if rule.metric.endswith("__null")}
    covered_ranges = {"cpu_util_percent", "mem_util_percent", "disk_io_percent", "event_time_s"}
    warnings = []
    for name, spec in contract["columns"].items():
        if spec.get("nullable") is False and f"{name}__null" not in covered_nulls:
            warnings.append(UsageRule(f"{name}__null", f"{name} NULL (contrat)", F.col(name).isNull(), WARNING))
        if ("minimum" in spec or "maximum" in spec) and name not in covered_ranges:
            low, high = spec.get("minimum"), spec.get("maximum")
            warnings.append(UsageRule(f"{name}__outside_contract", f"{name} hors de [{low}, {high}] (contrat)",
                                      _outside(name, low, high), WARNING))
        if "allowed" in spec:
            warnings.append(UsageRule(f"{name}__not_allowed", f"{name} hors de {spec['allowed']} (contrat)",
                                      ~F.col(name).isin(*spec["allowed"]), WARNING))
    return critical + warnings


def usage_profile(df: DataFrame, contract: dict[str, Any]) -> DataFrame:
    """One row per trace_day: row count, duplicate keys and rows breaking each rule."""
    rules = silver_usage_rules(contract)
    expected = set(contract["columns"])
    schema_mismatch = int(set(df.columns) != expected)
    profile = df.groupBy("trace_day").agg(
        F.count(F.lit(1)).alias("rows"),
        *[F.coalesce(F.sum(rule.violation.cast("long")), F.lit(0)).alias(rule.metric) for rule in rules],
    )
    duplicates = (
        df.groupBy("trace_day", "machine_id", "event_time_s").count()
        .filter(F.col("count") > 1)
        .groupBy("trace_day")
        .agg(F.count(F.lit(1)).alias("duplicate_keys"))
    )
    return (
        profile.join(duplicates, "trace_day", "left")
        .fillna({"duplicate_keys": 0})
        .withColumn("schema_mismatch", F.lit(schema_mismatch))
    )


def usage_profile_expectations(contract: dict[str, Any]) -> list[gxe.Expectation]:
    """GX expectations on the usage profile: every violation count must be 0."""
    days = contract["columns"].get("trace_day", {}).get("allowed")
    expectations: list[gxe.Expectation] = [
        gxe.ExpectTableRowCountToBeBetween(min_value=1, severity=CRITICAL,
                                           description="au moins un jour de mesures"),
        gxe.ExpectColumnValuesToBeBetween(column="rows", min_value=1, severity=CRITICAL,
                                          description="chaque jour contient des lignes"),
        gxe.ExpectColumnValuesToBeBetween(column="schema_mismatch", min_value=0, max_value=0, severity=CRITICAL,
                                          description="colonnes de Silver = colonnes du contrat"),
        gxe.ExpectColumnValuesToBeBetween(column="duplicate_keys", min_value=0, max_value=0, severity=CRITICAL,
                                          description="couple (machine_id, event_time_s) unique"),
    ]
    if days:
        expectations.append(gxe.ExpectColumnValuesToBeInSet(column="trace_day", value_set=list(days), severity=WARNING,
                                                            description="jours de la trace"))
    for rule in silver_usage_rules(contract):
        expectations.append(
            gxe.ExpectColumnValuesToBeBetween(column=rule.metric, min_value=0, max_value=0, severity=rule.severity,
                                              description=f"lignes avec {rule.description} : 0 attendu")
        )
    return expectations


def silver_meta_expectations(contract: dict[str, Any]) -> list[gxe.Expectation]:
    columns = list(contract["columns"])
    critical = [
        gxe.ExpectTableColumnsToMatchSet(column_set=columns, exact_match=True, severity=CRITICAL),
        gxe.ExpectTableRowCountToBeBetween(min_value=1, severity=CRITICAL),
        gxe.ExpectColumnValuesToNotBeNull(column="machine_id", severity=CRITICAL),
        gxe.ExpectColumnValuesToBeUnique(column="machine_id", severity=CRITICAL),
        gxe.ExpectColumnValuesToBeBetween(
            column="meta_first_seen_s", min_value=TRACE_START_S, max_value=TRACE_END_S, severity=CRITICAL
        ),
        # machine_meta keeps logging status events a little after the end of the usage
        # window (up to 696 633 s, 127 events on 109 machines): real data, not an error.
        # Only a negative time is blocking; past the trace end is reported.
        gxe.ExpectColumnValuesToBeBetween(column="meta_last_seen_s", min_value=TRACE_START_S, severity=CRITICAL),
        gxe.ExpectColumnValuesToBeBetween(
            column="meta_last_seen_s", min_value=TRACE_START_S, max_value=TRACE_END_S, severity=WARNING
        ),
        gxe.ExpectColumnPairValuesAToBeGreaterThanB(
            column_A="meta_last_seen_s", column_B="meta_first_seen_s", or_equal=True, severity=CRITICAL
        ),
    ]
    return merge_expectations(critical, contract_expectations(contract, WARNING))


def bronze_expectations(table_name: str) -> list[gxe.Expectation]:
    """Light structure checks on Bronze. Warnings only: they never stop the pipeline.

    Bronze is expected to contain the anomalies Silver cleans (out-of-range values,
    NULLs): these warnings measure them for the Data Docs.
    """
    table = BRONZE_TABLES[table_name]
    columns = [field.name for field in table.schema.fields] + [CORRUPT_RECORD_COLUMN, *METADATA_COLUMNS]
    expectations = [
        gxe.ExpectTableColumnsToMatchSet(column_set=columns, exact_match=True, severity=WARNING),
        gxe.ExpectTableRowCountToBeBetween(min_value=1, severity=WARNING),
        gxe.ExpectColumnValuesToBeNull(column=CORRUPT_RECORD_COLUMN, severity=WARNING),
        gxe.ExpectColumnValuesToNotBeNull(column="machine_id", severity=WARNING),
        gxe.ExpectColumnValuesToNotBeNull(column="time_stamp", severity=WARNING),
        gxe.ExpectColumnValuesToNotBeNull(column="_ingest_run_id", severity=WARNING),
        gxe.ExpectColumnValuesToBeBetween(
            column="time_stamp", min_value=TRACE_START_S, max_value=TRACE_END_S, severity=WARNING
        ),
    ]
    if table_name == "machine_usage":
        expectations += [
            gxe.ExpectColumnValuesToBeBetween(column="cpu_util_percent", min_value=0, max_value=100, severity=WARNING),
            gxe.ExpectColumnValuesToBeBetween(column="mem_util_percent", min_value=0, max_value=100, severity=WARNING),
            gxe.ExpectColumnValuesToBeBetween(column="disk_io_percent", min_value=-1, max_value=101, severity=WARNING),
        ]
    return expectations


def get_context(project_root: Path):
    """File context in ``<project>/gx``: suites, checkpoints, results and Data Docs."""
    return gx.get_context(mode="file", project_root_dir=str(project_root))


def _batch_definition(context, asset_name: str):
    # persist=False: by default GX caches the whole DataFrame in Spark, which does
    # not fit in the notebook container for the 247 M rows of machine_usage.
    try:
        data_source = context.data_sources.get(DATA_SOURCE_NAME)
        if getattr(data_source, "persist", False):
            raise LookupError("recreate without persist")
    except (KeyError, ValueError, LookupError):
        data_source = context.data_sources.add_or_update_spark(name=DATA_SOURCE_NAME, persist=False)
    try:
        asset = data_source.get_asset(asset_name)
    except LookupError:
        asset = data_source.add_dataframe_asset(name=asset_name)
    try:
        return asset.get_batch_definition(BATCH_DEFINITION_NAME)
    except KeyError:
        return asset.add_batch_definition_whole_dataframe(BATCH_DEFINITION_NAME)


def run_table_check(context, check: TableCheck, df: DataFrame, build_data_docs: bool = True):
    """Register the suite, validation definition and checkpoint, then validate ``df``.

    Everything is (re)written from code at each run, so the code stays the single
    source of truth. Returns the ``CheckpointResult``.
    """
    suite = context.suites.add_or_update(
        gx.ExpectationSuite(name=check.suite_name, expectations=[e.copy() for e in check.expectations])
    )
    validation = context.validation_definitions.add_or_update(
        gx.ValidationDefinition(
            name=f"{check.suite_name}_validation",
            data=_batch_definition(context, check.suite_name),
            suite=suite,
        )
    )
    actions = [UpdateDataDocsAction(name="update_data_docs")] if build_data_docs else []
    checkpoint = context.checkpoints.add_or_update(
        gx.Checkpoint(
            name=f"{check.suite_name}_checkpoint",
            validation_definitions=[validation],
            actions=actions,
            result_format=ResultFormat.SUMMARY,
        )
    )
    return checkpoint.run(batch_parameters={"dataframe": df})


def _severity(config) -> str:
    severity = getattr(config, "severity", None) or CRITICAL
    return str(getattr(severity, "value", severity))


def summarize_checkpoint(result) -> dict[str, Any]:
    """Short, JSON-ready summary of a checkpoint run, split by severity."""
    failed: list[dict[str, Any]] = []
    evaluated = 0
    for validation_result in result.run_results.values():
        for expectation_result in validation_result.results:
            evaluated += 1
            if expectation_result.success:
                continue
            config = expectation_result.expectation_config
            details = expectation_result.result or {}
            failed.append(
                {
                    "expectation": config.type,
                    "kwargs": {k: v for k, v in config.kwargs.items() if k not in ("batch_id",)},
                    "severity": _severity(config),
                    "unexpected_count": details.get("unexpected_count"),
                    "unexpected_percent": details.get("unexpected_percent"),
                    "observed_value": details.get("observed_value"),
                    "exception": (expectation_result.exception_info or {}).get("exception_message"),
                }
            )
    critical = [item for item in failed if item["severity"] == CRITICAL.value]
    return {
        "evaluated": evaluated,
        "failed": len(failed),
        "failed_critical": len(critical),
        "failed_warning": len(failed) - len(critical),
        "blocking": bool(critical),
        "failures": failed,
    }


def data_docs_index(context) -> str | None:
    sites = context.get_docs_sites_urls()
    return sites[0]["site_url"] if sites else None
