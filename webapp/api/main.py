"""CloudOpt web API: the data behind the React site (webapp/frontend).

    uvicorn main:app --host 0.0.0.0 --port 8000

Reads PostgreSQL (schema gold for the analytics, schema live for the stream written by
06c_stream_predict.py), the JSON reports of the pipelines (reports/, mounted read-only)
and the MLflow registry. Serves the built React app on / and pushes the live state of
the stream every 2 s on the WebSocket /ws/live.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from contextlib import contextmanager
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import psycopg
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from psycopg.rows import dict_row

REPORTS = Path(os.environ.get("CLOUDOPT_REPORTS", "/workspace/reports"))
STATIC = Path(os.environ.get("CLOUDOPT_STATIC", Path(__file__).parent / "static"))
DSN = os.environ.get(
    "CLOUDOPT_PG_DSN",
    f"host={os.environ.get('PGHOST', 'postgres')} port=5432 dbname=cloudopt user=cloudopt "
    f"password={os.environ.get('CLOUDOPT_DB_PASSWORD', 'cloudopt')}",
)
MLFLOW = os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000")
MODEL_NAME = "cloudopt-cpu-overload"

# Links shown in the site: the browser reaches the tools through the host ports.
LINKS = {
    "grafana": os.environ.get("LINK_GRAFANA", "http://localhost:3000"),
    "superset": os.environ.get("LINK_SUPERSET", "http://localhost:8088"),
    "mlflow": os.environ.get("LINK_MLFLOW", "http://localhost:5001"),
    "airflow": os.environ.get("LINK_AIRFLOW", "http://localhost:8080"),
    "kafka_ui": os.environ.get("LINK_KAFKA_UI", "http://localhost:8085"),
    "minio": os.environ.get("LINK_MINIO", "http://localhost:9101"),
}
# Health checks from inside the Compose network.
SERVICES = {
    "grafana": "http://grafana:3000/api/health",
    "superset": "http://superset:8088/health",
    "mlflow": f"{MLFLOW}/health",
    "airflow": "http://airflow-apiserver:8080/api/v2/monitor/health",
    "kafka_ui": "http://kafka-ui:8080/",
    "minio": "http://minio:9000/minio/health/live",
}

app = FastAPI(title="CloudOpt API")


def clean(value):
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, dict):
        return {k: clean(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [clean(v) for v in value]
    return value


@contextmanager
def db():
    with psycopg.connect(DSN, row_factory=dict_row, connect_timeout=5) as connection:
        yield connection


def rows(sql: str, params: tuple = ()) -> list[dict]:
    with db() as connection:
        return clean(connection.execute(sql, params).fetchall())


def table_exists(name: str) -> bool:
    return bool(rows("SELECT to_regclass(%s) IS NOT NULL AS ok", (name,))[0]["ok"])


def report(path: str) -> dict | None:
    file = REPORTS / path
    return json.loads(file.read_text()) if file.exists() else None


def http_json(url: str, timeout: float = 3.0):
    import urllib.request

    with urllib.request.urlopen(url, timeout=timeout) as response:
        return json.loads(response.read() or b"null")


# ----------------------------------------------------------------------------- overview


@app.get("/api/overview")
def overview() -> dict:
    cube = rows("SELECT measure_count, machine_count, cpu_avg, cpu_p95, mem_avg, mem_p95, "
                "cpu_overload_rate_pct, mem_overload_rate_pct FROM gold.usage_cube WHERE grain = 'all'")
    days = rows("SELECT trace_day, measure_count FROM gold.usage_cube WHERE grain = 'trace_day' ORDER BY 1")
    bronze, silver, gold = (report(f"validation/{n}") for n in
                            ("02_bronze_ingestion.json", "03_silver_build.json", "04_gold_build.json"))
    return {
        "gold": cube[0] if cube else None,
        "days": days,
        "rows": {
            "bronze": bronze and bronze["tables"]["machine_usage"]["rows"],
            "silver": silver and silver["tables"]["machine_usage"]["silver_rows"],
            "removed": silver and silver["tables"]["machine_usage"]["removed_rows_total"],
            "gold_features": gold and gold["tables"]["overload_features"]["rows"],
        },
        "champion": champion(),
        "links": LINKS,
    }


@app.get("/api/services")
def services() -> dict:
    import urllib.error
    import urllib.request

    status = {}
    for name, url in SERVICES.items():
        try:
            urllib.request.urlopen(url, timeout=1.5)
            status[name] = "up"
        except urllib.error.HTTPError:
            status[name] = "up"  # it answered
        except Exception:  # noqa: BLE001
            status[name] = "down"
    streaming = None
    if table_exists("live.stream_batches"):
        last = rows("SELECT processed_at FROM live.stream_batches ORDER BY batch_id DESC LIMIT 1")
        streaming = last[0]["processed_at"] if last else None
    return {"services": status, "links": LINKS, "last_batch_at": streaming}


# --------------------------------------------------------------------------------- gold


@app.get("/api/gold")
def gold() -> dict:
    hourly = rows(
        "SELECT hour_ts, sum(cpu_avg * measure_count) / sum(measure_count) AS cpu_avg, avg(cpu_p95) AS cpu_p95, "
        "sum(mem_avg * measure_count) / sum(measure_count) AS mem_avg, "
        "100.0 * sum(cpu_overload_count) / sum(measure_count) AS cpu_overload_pct, "
        "count(*) FILTER (WHERE cpu_p95 >= 80) AS saturated_machines "
        "FROM gold.fact_usage_hourly GROUP BY hour_ts ORDER BY hour_ts")
    profile = rows("SELECT hour_of_day, cpu_avg, cpu_p95, mem_avg, cpu_overload_rate_pct FROM gold.usage_cube "
                   "WHERE grain = 'hour_of_day' ORDER BY hour_of_day")
    days = rows("SELECT trace_day, measure_count, machine_count, cpu_avg, cpu_p95, cpu_overload_rate_pct "
                "FROM gold.usage_cube WHERE grain = 'trace_day' ORDER BY trace_day")
    machines = rows("SELECT machine_id, failure_domain_1, cpu_avg, cpu_p95, mem_avg, cpu_overload_rate_pct "
                    "FROM gold.usage_cube WHERE grain = 'machine' ORDER BY cpu_overload_rate_pct DESC NULLS LAST "
                    "LIMIT 15")
    domains = rows("SELECT failure_domain_1, machine_count, cpu_avg, cpu_p95, cpu_overload_rate_pct "
                   "FROM gold.usage_cube WHERE grain = 'failure_domain_1' ORDER BY cpu_overload_rate_pct DESC "
                   "NULLS LAST LIMIT 12")
    return {"hourly": hourly, "profile": profile, "days": days, "machines": machines, "domains": domains,
            "links": LINKS}


METRICS = {
    # metric -> (weighted average, p95 column, overload rate column)
    "cpu": ("cpu_avg", "cpu_p95", "cpu_overload_rate_pct"),
    "mem": ("mem_avg", "mem_p95", "mem_overload_rate_pct"),
}


def _filters(days: str | None, domain: int | None, machine: str | None, hour: int | None,
             skip: set[str] = frozenset()) -> tuple[str, list]:
    """WHERE clause of gold.fact_usage_hourly for the active slicers (``skip`` keeps one out)."""
    clauses, params = [], []
    if days and "days" not in skip:
        values = sorted({int(d) for d in days.split(",") if d.strip().isdigit()})
        if values:
            clauses.append("trace_day = ANY(%s)")
            params.append(values)
    if domain is not None and "domain" not in skip:
        clauses.append("failure_domain_1 = %s")
        params.append(domain)
    if machine and "machine" not in skip:
        clauses.append("machine_id = %s")
        params.append(machine)
    if hour is not None and "hour" not in skip:
        clauses.append("hour_of_day = %s")
        params.append(hour)
    return ("WHERE " + " AND ".join(clauses)) if clauses else "", params


@app.get("/api/gold/explore")
def gold_explore(metric: str = "cpu", days: str | None = None, domain: int | None = None,
                 machine: str | None = None, hour: int | None = None) -> dict:
    """Interactive Gold report: every visual is filtered by the other slicers (cross-filtering).

    A visual never filters itself: the day chart ignores the day filter and highlights the
    selection instead, the same for domains, hours and machines (as in Power BI).
    """
    if metric not in METRICS:
        raise HTTPException(400, f"metric must be one of {sorted(METRICS)}")
    avg, p95, rate = METRICS[metric]
    agg = (f"sum({avg} * measure_count) / nullif(sum(measure_count), 0) AS avg, avg({p95}) AS p95, "
           f"sum({rate} * measure_count) / nullif(sum(measure_count), 0) AS overload_pct, "
           f"count(*) FILTER (WHERE {p95} >= 80) AS saturated_hours, sum(measure_count) AS measures")
    args = (days, domain, machine, hour)
    where, params = _filters(*args)
    with db() as c:
        q = lambda sql, p: clean(c.execute(sql, p).fetchall())  # noqa: E731
        kpis = q(f"SELECT {agg}, count(DISTINCT machine_id) AS machines, count(*) AS machine_hours "
                 f"FROM gold.fact_usage_hourly {where}", params)[0]
        hourly = q(f"SELECT hour_ts, trace_day, {agg} FROM gold.fact_usage_hourly {where} "
                   f"GROUP BY hour_ts, trace_day ORDER BY hour_ts", params)
        w, p = _filters(*args, skip={"days"})
        by_day = q(f"SELECT trace_day, {agg}, count(DISTINCT machine_id) AS machines FROM gold.fact_usage_hourly {w} "
                   f"GROUP BY trace_day ORDER BY trace_day", p)
        w, p = _filters(*args, skip={"days", "hour"})
        heat = q(f"SELECT trace_day, hour_of_day, {agg} FROM gold.fact_usage_hourly {w} "
                 f"GROUP BY trace_day, hour_of_day", p)
        w, p = _filters(*args, skip={"hour"})
        by_hour = q(f"SELECT hour_of_day, {agg} FROM gold.fact_usage_hourly {w} GROUP BY hour_of_day "
                    f"ORDER BY hour_of_day", p)
        w, p = _filters(*args, skip={"domain", "machine"})
        domains = q(f"SELECT failure_domain_1 AS domain, {agg}, count(DISTINCT machine_id) AS machines "
                    f"FROM gold.fact_usage_hourly {w} GROUP BY failure_domain_1 "
                    f"ORDER BY overload_pct DESC NULLS LAST LIMIT 15", p)
        if domain is not None and all(d["domain"] != domain for d in domains):
            w, p = _filters(*args, skip={"machine"})
            domains += q(f"SELECT failure_domain_1 AS domain, {agg}, count(DISTINCT machine_id) AS machines "
                         f"FROM gold.fact_usage_hourly {w} GROUP BY failure_domain_1", p)
        w, p = _filters(*args, skip={"machine"})
        machines = q(f"SELECT machine_id, min(failure_domain_1) AS domain, {agg} FROM gold.fact_usage_hourly {w} "
                     f"GROUP BY machine_id ORDER BY overload_pct DESC NULLS LAST, avg DESC LIMIT 15", p)
        if machine and all(m["machine_id"] != machine for m in machines):
            w, p = _filters(*args)
            machines += q(f"SELECT machine_id, min(failure_domain_1) AS domain, {agg} FROM gold.fact_usage_hourly {w} "
                          f"GROUP BY machine_id", p)
        detail = None
        if machine:
            w, p = _filters(days, None, machine, None)
            detail = q(f"SELECT hour_ts, {avg} AS avg, {p95} AS p95, {rate} AS overload_pct, measure_count "
                       f"FROM gold.fact_usage_hourly {w} ORDER BY hour_ts", p)
    return {"metric": metric, "filters": {"days": days, "domain": domain, "machine": machine, "hour": hour},
            "kpis": kpis, "hourly": hourly, "by_day": by_day, "heat": heat, "by_hour": by_hour,
            "domains": domains, "machines": machines, "machine_detail": detail}


@app.get("/api/gold/search")
def gold_search(q: str = "") -> dict:
    """Machines and failure domains whose id starts with the typed text (slicer search)."""
    text = q.strip()
    machines = rows("SELECT machine_id FROM gold.usage_cube WHERE grain = 'machine' AND machine_id ILIKE %s "
                    "ORDER BY length(machine_id), machine_id LIMIT 8", (f"{text}%" if text.startswith("m_") else f"m_{text}%",))
    domains = rows("SELECT failure_domain_1 FROM gold.usage_cube WHERE grain = 'failure_domain_1' "
                   "AND failure_domain_1::text LIKE %s ORDER BY failure_domain_1 LIMIT 8", (f"{text}%",)) \
        if text.isdigit() else []
    return {"machines": [r["machine_id"] for r in machines], "domains": [r["failure_domain_1"] for r in domains]}


# -------------------------------------------------------------------------------- model


def champion() -> dict | None:
    try:
        version = http_json(f"{MLFLOW}/api/2.0/mlflow/registered-models/alias?name={MODEL_NAME}&alias=champion")
    except Exception:  # noqa: BLE001
        return None
    v = version.get("model_version", {})
    tags = {t["key"]: t["value"] for t in v.get("tags", [])}
    return {"version": int(v.get("version", 0)), "round": tags.get("round"), "threshold": tags.get("threshold"),
            "operating_threshold": tags.get("operating_threshold"), "run_id": v.get("run_id"),
            "promoted_at": tags.get("promoted_at")}


@app.get("/api/model")
def model() -> dict:
    def candidates(path: str, round_name: str) -> list[dict]:
        data = report(path)
        if not data:
            return []
        out = []
        for key, c in data["candidates"].items():
            m = c["validation"]
            out.append({"round": round_name, "name": key, "type": c["candidate_type"], "threshold": c.get("threshold"),
                        "precision": m["precision"], "recall": m["recall"], "f1": m["f1"], "pr_auc": m["pr_auc"],
                        "false_alerts": m["false_alerts_per_machine_hour"]})
        return out

    def test(path: str) -> dict | None:
        data = report(path)
        if not data:
            return None
        return {k: {"name": data[k]["name"], "validation": data[k]["validation"], "test": data[k]["test"]}
                for k in ("model", "reference_rule")}

    r2 = report("ml/r2/05_validation_results.json")
    features = []
    if r2 and "gbt_slow" in r2["candidates"]:
        top = r2["candidates"]["gbt_slow"].get("top_features") or {}
        features = [{"name": k, "weight": v} for k, v in (top.items() if isinstance(top, dict) else top)][:10]
    return {
        "champion": champion(),
        "candidates": candidates("ml/05_validation_results.json", "baseline") + candidates(
            "ml/r2/05_validation_results.json", "r2"),
        "test": {"baseline": test("ml/05b_test_evaluation.json"), "r2": test("ml/r2/05b_test_evaluation.json")},
        "operating": report("ml/05d_operating_threshold.json"),
        "promotion": report("ml/05c_promotion.json"),
        "features": features,
        "stream": report("streaming/06d_stream_evaluation.json"),
        "links": LINKS,
    }


@app.get("/api/model/histogram")
def model_histogram(run_id: str | None = None) -> dict:
    """Validation score histogram of a run (default: the champion), from its MLflow artifact.

    1000 bins per class: the site recomputes precision, recall, F1 and false alerts at any
    threshold, exactly as 05_train_compare_models.py did on day 6.
    """
    import urllib.request

    run_id = run_id or (champion() or {}).get("run_id")
    if not run_id:
        raise HTTPException(503, "MLflow unreachable")
    url = f"{MLFLOW}/get-artifact?path=validation/score_histogram.json&run_uuid={run_id}"
    with urllib.request.urlopen(url, timeout=5) as response:
        raw = json.loads(response.read())
    bins = [[0, 0] for _ in range(1000)]
    for key, count in raw.items():
        b, label = (int(x) for x in key.split(":"))
        bins[min(b, 999)][label] += int(count)
    return {"run_id": run_id, "seconds_per_row": 10, "bins": bins}


# ----------------------------------------------------------------------------- pipeline


@app.get("/api/pipeline")
def pipeline() -> dict:
    bronze, silver, quality, gold_build, pg = (report(f"validation/{n}") for n in (
        "02_bronze_ingestion.json", "03_silver_build.json", "03b_silver_quality.json", "04_gold_build.json",
        "04b_gold_postgres.json"))
    quality_tables = {}
    if quality:
        quality_tables = {k: {f: v[f] for f in ("evaluated", "failed_critical", "failed_warning", "blocking")}
                          for k, v in quality["tables"].items()}
    return {
        "stages": [
            {"key": "raw", "title": "Trace Alibaba 2018", "rows": None, "detail": "CSV 9 Go, SHA-256 vérifié"},
            {"key": "bronze", "title": "Bronze", "rows": bronze and bronze["tables"]["machine_usage"]["rows"],
             "detail": "Delta brut, lignage d'ingestion"},
            {"key": "silver", "title": "Silver", "rows": silver and silver["tables"]["machine_usage"]["silver_rows"],
             "detail": f"{silver['tables']['machine_usage']['removed_rows_total']} lignes retirées" if silver else ""},
            {"key": "quality", "title": "Qualité", "rows": None,
             "detail": "porte réussie" if quality and quality["passed"] else "porte en échec", "ok": bool(quality and quality["passed"])},
            {"key": "gold", "title": "Gold", "rows": gold_build and gold_build["tables"]["overload_features"]["rows"],
             "detail": "fait horaire, cube, features ML"},
            {"key": "postgres", "title": "PostgreSQL",
             "rows": pg and sum(t["postgres_rows"] for t in pg["tables"].values()),
             "detail": "tables des tableaux de bord"},
            {"key": "ml", "title": "Modèle", "rows": None, "detail": "MLflow, alias champion"},
        ],
        "quality": quality_tables,
        "gold": gold_build and {"duration_seconds": gold_build.get("duration_seconds"),
                                "checks": gold_build.get("checks"),
                                "generated_at": gold_build.get("generated_at_utc")},
        "airflow": [r for r in (report("airflow/dag_run.json"), report("airflow/dag_run_full.json")) if r],
        "ci": report("ci/local_ci.json"),
        "links": LINKS,
    }


# --------------------------------------------------------------------------------- live


def live_state(machine: str | None) -> dict:
    if not table_exists("live.stream_batches"):
        return {"active": False, "reason": "no_tables"}
    with db() as c:
        batches = clean(c.execute(
            "SELECT batch_id, processed_at, input_rows, scored_rows, eligible_rows, predicted_rows, alerts, machines, "
            "min_event_ts, max_event_ts, processing_seconds, mean_latency_seconds, max_latency_seconds, "
            "model_version FROM live.stream_batches ORDER BY batch_id DESC LIMIT 60").fetchall())
        progress = []
        if table_exists("live.kafka_progress"):
            progress = clean(c.execute(
                "SELECT batch_id, reported_at, kafka_latest_offset, spark_end_offset, lag_messages, input_rows, "
                "input_rows_per_second, processed_rows_per_second FROM live.kafka_progress "
                "ORDER BY batch_id DESC LIMIT 60").fetchall())
        last_batch = batches[0]["batch_id"] if batches else None
        measures = clean(c.execute(
            "SELECT machine_id, event_ts, cpu_util_percent, mem_util_percent, overload_probability, "
            "predicted_overload, threshold, kafka_ts, scored_at, batch_id FROM live.predictions "
            "WHERE batch_id = %s ORDER BY event_time_s DESC, machine_id LIMIT 14", (last_batch,)).fetchall()) \
            if last_batch is not None else []
        alerts = clean(c.execute(
            "SELECT machine_id, event_ts, cpu_util_percent, overload_probability, scored_at, batch_id "
            "FROM live.alerts WHERE batch_id >= %s ORDER BY batch_id DESC, event_time_s DESC LIMIT 12",
            ((last_batch or 0) - 200,)).fetchall())
        totals = clean(c.execute(
            "SELECT (SELECT sum(scored_rows) FROM live.stream_batches) AS predictions, "
            "(SELECT sum(alerts) FROM live.stream_batches) AS alerts, "
            "(SELECT count(*) FROM live.stream_batches) AS batches").fetchone())
        followed = []
        if machine:
            followed = clean(c.execute(
                "SELECT event_ts, cpu_util_percent, overload_probability, threshold, predicted_overload FROM "
                "(SELECT * FROM live.predictions WHERE machine_id = %s ORDER BY event_time_s DESC LIMIT 120) t "
                "ORDER BY event_ts", (machine,)).fetchall())
    age = None
    if batches:
        age = (datetime.utcnow() - datetime.fromisoformat(batches[0]["processed_at"])).total_seconds()
    return {"active": age is not None and age < 30, "seconds_since_last_batch": age, "batches": batches[::-1],
            "progress": progress[::-1], "measures": measures, "alerts": alerts, "totals": totals,
            "machine": machine, "followed": followed, "server_time": datetime.utcnow().isoformat()}


_quality_cache: dict = {"at": 0.0, "value": None}


def live_quality() -> dict | None:
    """Precision and recall of the last ~10 minutes of predictions whose 5-minute future is known."""
    if time.monotonic() - _quality_cache["at"] < 10:
        return _quality_cache["value"]
    value = None
    if table_exists("live.predictions"):
        value = rows(
            "WITH recent AS (SELECT * FROM live.predictions WHERE batch_id >= "
            "  (SELECT max(batch_id) - 90 FROM live.stream_batches)), "
            "s AS (SELECT predicted_overload, has_sufficient_history, event_time_s, "
            "  max(cpu_util_percent) OVER (PARTITION BY machine_id ORDER BY event_time_s "
            "    RANGE BETWEEN 10 FOLLOWING AND 300 FOLLOWING) AS future_cpu, "
            "  max(event_time_s) OVER () AS last_t FROM recent) "
            "SELECT count(*) AS checked, "
            "  sum((predicted_overload AND future_cpu >= 80)::int)::float / nullif(sum(predicted_overload::int), 0) AS precision, "
            "  sum((predicted_overload AND future_cpu >= 80)::int)::float / nullif(sum((future_cpu >= 80)::int), 0) AS recall "
            "FROM s WHERE has_sufficient_history AND future_cpu IS NOT NULL AND event_time_s <= last_t - 300")[0]
    _quality_cache.update(at=time.monotonic(), value=value)
    return value


@app.get("/api/live")
def live(machine: str | None = None) -> dict:
    return {**live_state(machine), "quality": live_quality()}


@app.get("/api/live/machines")
def live_machines() -> list[str]:
    if not table_exists("live.alerts"):
        return []
    return [r["machine_id"] for r in rows(
        "SELECT machine_id FROM live.alerts GROUP BY machine_id ORDER BY count(*) DESC LIMIT 40")]


@app.websocket("/ws/live")
async def ws_live(socket: WebSocket) -> None:
    await socket.accept()
    machine = socket.query_params.get("machine") or None
    try:
        # The page reconnects with ?machine=... when another machine is followed.
        while True:
            state = await asyncio.to_thread(live, machine)
            await socket.send_text(json.dumps(state))
            await asyncio.sleep(2)
    except WebSocketDisconnect:
        return


@app.get("/api/health")
def health() -> dict:
    try:
        rows("SELECT 1 AS ok")
        return {"api": "ok", "postgres": "ok"}
    except Exception as error:  # noqa: BLE001
        raise HTTPException(503, f"postgres: {error}") from error


# ------------------------------------------------------------------------- React build

if (STATIC / "assets").exists():
    app.mount("/assets", StaticFiles(directory=STATIC / "assets"), name="assets")


@app.get("/{path:path}", include_in_schema=False)
def spa(path: str):
    file = STATIC / path
    if path and file.is_file():
        return FileResponse(file)
    index = STATIC / "index.html"
    if not index.exists():
        raise HTTPException(404, "frontend not built")
    return FileResponse(index)
