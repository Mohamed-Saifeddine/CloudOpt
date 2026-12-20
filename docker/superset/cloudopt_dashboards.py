#!/usr/bin/env python3
"""Create the CloudOpt Gold dashboard in Superset through its REST API.

Run it in the Superset container, after 04b_load_gold_postgres.py:
    docker compose exec -T superset python - < docker/superset/cloudopt_dashboards.py

It registers the PostgreSQL database ``cloudopt`` (role cloudopt, schema gold), the
datasets ``gold.fact_usage_hourly`` and ``gold.usage_cube`` with their metrics, the
charts and the dashboard ``/superset/dashboard/cloudopt-gold/``.

The script is idempotent: each object is found by name and updated, never duplicated.
Run it again after changing it; changes made by hand in Superset to these charts are
overwritten, other charts are left alone.

Environment (set by docker-compose): SUPERSET_ADMIN_USER, SUPERSET_ADMIN_PASSWORD,
CLOUDOPT_DB_PASSWORD. SUPERSET_URL defaults to http://localhost:8088.
"""

from __future__ import annotations

import json
import os
import sys
import time

import requests

URL = os.environ.get("SUPERSET_URL", "http://localhost:8088").rstrip("/")
DATABASE_NAME = "CloudOpt Gold (PostgreSQL)"
DASHBOARD_SLUG = "cloudopt-gold"
DASHBOARD_TITLE = "CloudOpt Gold : charge et surcharge"

# Weighted by measure_count, so an hour with few measures weighs less.
FACT_METRICS = {
    "cpu_moyen": ("CPU moyen (%)", "SUM(cpu_avg * measure_count) / NULLIF(SUM(measure_count), 0)"),
    "mem_moyenne": ("Mémoire moyenne (%)", "SUM(mem_avg * measure_count) / NULLIF(SUM(measure_count), 0)"),
    "cpu_p95_machines": ("CPU p95 (moyenne des machines)", "AVG(cpu_p95)"),
    "mem_p95_machines": ("Mémoire p95 (moyenne des machines)", "AVG(mem_p95)"),
    "surcharge_cpu": ("Surcharge CPU (% des mesures >= 80 %)",
                      "100.0 * SUM(cpu_overload_count) / NULLIF(SUM(measure_count), 0)"),
    "surcharge_mem": ("Surcharge mémoire (% des mesures >= 80 %)",
                      "SUM(mem_overload_rate_pct * measure_count) / NULLIF(SUM(measure_count), 0)"),
    "machines_cpu_saturees": ("Machines avec CPU p95 >= 80 %", "COUNT(*) FILTER (WHERE cpu_p95 >= 80)"),
    "machines_mem_saturees": ("Machines avec mémoire p95 >= 80 %", "COUNT(*) FILTER (WHERE mem_p95 >= 80)"),
    "machines": ("Machines", "COUNT(DISTINCT machine_id)"),
}
# usage_cube has one row per group at each grain: MAX() reads that row's value.
CUBE_METRICS = {
    "cube_cpu_moyen": ("CPU moyen", "MAX(cpu_avg)"),
    "cube_cpu_p95": ("CPU p95", "MAX(cpu_p95)"),
    "cube_mem_moyenne": ("Mémoire moyenne", "MAX(mem_avg)"),
    "cube_mem_p95": ("Mémoire p95", "MAX(mem_p95)"),
    "cube_surcharge_cpu": ("Surcharge CPU", "MAX(cpu_overload_rate_pct)"),
    "cube_surcharge_mem": ("Surcharge mémoire", "MAX(mem_overload_rate_pct)"),
    "cube_machines": ("Machines", "MAX(machine_count)"),
    "cube_mesures": ("Mesures", "MAX(measure_count)"),
}


class ThrottledSession(requests.Session):
    """Superset limits the API to 50 requests per second (HTTP 429): wait and retry."""

    def request(self, method, url, *args, **kwargs):
        for attempt in range(8):
            time.sleep(0.05)
            response = super().request(method, url, *args, **kwargs)
            if response.status_code != 429:
                return response
            time.sleep(min(2 ** attempt * 0.5, 10))
        return response


class Superset:
    def __init__(self) -> None:
        self.http = ThrottledSession()
        token = self._ok(self.http.post(f"{URL}/api/v1/security/login", json={
            "username": os.environ["SUPERSET_ADMIN_USER"],
            "password": os.environ["SUPERSET_ADMIN_PASSWORD"],
            "provider": "db", "refresh": True,
        }))["access_token"]
        self.http.headers["Authorization"] = f"Bearer {token}"
        csrf = self._ok(self.http.get(f"{URL}/api/v1/security/csrf_token/"))["result"]
        self.http.headers.update({"X-CSRFToken": csrf, "Referer": URL})

    @staticmethod
    def _ok(response: requests.Response) -> dict:
        if response.status_code >= 400:
            raise SystemExit(f"{response.request.method} {response.url} -> {response.status_code}: {response.text[:800]}")
        return response.json()

    def get(self, path: str, **params) -> dict:
        return self._ok(self.http.get(f"{URL}/api/v1/{path}", params=params))

    def find(self, resource: str, column: str, value: str) -> int | None:
        query = {"filters": [{"col": column, "opr": "eq", "value": value}], "page_size": 100}
        ids = self.get(f"{resource}/", q=json.dumps(query)).get("ids", [])
        return ids[0] if ids else None

    def upsert(self, resource: str, column: str, value: str, payload: dict, update: dict | None = None) -> int:
        existing = self.find(resource, column, value)
        if existing is None:
            return self._ok(self.http.post(f"{URL}/api/v1/{resource}/", json=payload))["id"]
        self._ok(self.http.put(f"{URL}/api/v1/{resource}/{existing}", json=update or payload))
        return existing


def database(api: Superset) -> int:
    password = os.environ["CLOUDOPT_DB_PASSWORD"]
    payload = {
        "database_name": DATABASE_NAME,
        "sqlalchemy_uri": f"postgresql+psycopg2://cloudopt:{password}@postgres:5432/cloudopt",
        "expose_in_sqllab": True,
        "allow_run_async": False,
    }
    return api.upsert("database", "database_name", DATABASE_NAME, payload)


def dataset(api: Superset, database_id: int, table: str, metrics: dict, main_dttm_col: str | None) -> int:
    query = {"filters": [{"col": "table_name", "opr": "eq", "value": table},
                         {"col": "schema", "opr": "eq", "value": "gold"}]}
    ids = api.get("dataset/", q=json.dumps(query)).get("ids", [])
    if ids:
        dataset_id = ids[0]
        # Pick up columns added to the Gold table since the dataset was created.
        api._ok(api.http.put(f"{URL}/api/v1/dataset/{dataset_id}/refresh"))
    else:
        dataset_id = api._ok(api.http.post(f"{URL}/api/v1/dataset/", json={
            "database": database_id, "schema": "gold", "table_name": table}))["id"]
    current = api.get(f"dataset/{dataset_id}")["result"]
    kept = [
        {key: m[key] for key in ("id", "metric_name", "expression", "verbose_name", "d3format") if m.get(key) is not None}
        for m in current["metrics"] if m["metric_name"] not in metrics
    ]
    by_name = {m["metric_name"]: m["id"] for m in current["metrics"]}
    ours = []
    for name, (label, expression) in metrics.items():
        counts = expression.startswith("COUNT") or name in ("cube_machines", "cube_mesures")
        metric = {"metric_name": name, "verbose_name": label, "expression": expression,
                  "d3format": ",d" if counts else ",.1f"}
        if name in by_name:
            metric["id"] = by_name[name]
        ours.append(metric)
    update = {"metrics": kept + ours}
    if main_dttm_col:
        update["main_dttm_col"] = main_dttm_col
    api._ok(api.http.put(f"{URL}/api/v1/dataset/{dataset_id}", json=update))
    return dataset_id


def grain(value: str) -> dict:
    return {"expressionType": "SIMPLE", "clause": "WHERE", "subject": "grain", "operator": "==", "comparator": value}


def chart(api: Superset, name: str, viz: str, dataset_id: int, params: dict) -> int:
    params = {"viz_type": viz, "datasource": f"{dataset_id}__table", **params}
    payload = {"slice_name": name, "viz_type": viz, "datasource_id": dataset_id, "datasource_type": "table",
               "params": json.dumps(params)}
    return api.upsert("chart", "slice_name", name, payload)


def charts(api: Superset, fact: int, cube: int) -> list[list[tuple[int, str, int, int]]]:
    """Create the charts; return the dashboard rows as (chart id, name, width /12, height)."""
    def big_number(name: str, metric: str, fmt: str, subheader: str) -> tuple[int, str, int, int]:
        chart_id = chart(api, name, "big_number_total", cube, {
            "metric": metric, "adhoc_filters": [grain("all")], "y_axis_format": fmt, "subheader": subheader,
        })
        return chart_id, name, 2, 30

    timeseries_common = {
        "x_axis": "hour_ts", "time_grain_sqla": "PT1H", "time_range": "No filter",
        "adhoc_filters": [], "row_limit": 10000, "rich_tooltip": True, "show_legend": True,
        "legendOrientation": "bottom", "y_axis_format": ",.1f", "truncateYAxis": False,
        "x_axis_title": "Temps de trace (1970-01-01 = jour 0)", "x_axis_title_margin": 30,
    }

    def series(name: str, viz: str, metrics: list[str], extra: dict | None = None) -> tuple[int, str, int, int]:
        chart_id = chart(api, name, viz, fact, {**timeseries_common, "metrics": metrics, **(extra or {})})
        return chart_id, name, 6, 50

    cube_bar_common = {"adhoc_filters": [], "row_limit": 1000, "show_legend": True, "legendOrientation": "bottom",
                       "y_axis_format": ",.1f", "rich_tooltip": True, "time_range": "No filter"}

    row1 = [
        big_number("Mesures agrégées", "cube_mesures", ",d", "lignes Silver dans Gold"),
        big_number("Machines suivies", "cube_machines", ",d", "machines dans la trace"),
        big_number("CPU moyen", "cube_cpu_moyen", ".1f", "% sur 8 jours"),
        big_number("CPU p95", "cube_cpu_p95", ".1f", "% (95e centile exact)"),
        big_number("Surcharge CPU", "cube_surcharge_cpu", ".2f", "% des mesures avec CPU >= 80 %"),
        big_number("Surcharge mémoire", "cube_surcharge_mem", ".2f", "% des mesures avec mémoire >= 80 %"),
    ]
    row2 = [
        series("CPU par heure de trace", "echarts_timeseries_line", ["cpu_moyen", "cpu_p95_machines"],
               {"y_axis_bounds": [0, 100]}),
        series("Mémoire par heure de trace", "echarts_timeseries_line", ["mem_moyenne", "mem_p95_machines"],
               {"y_axis_bounds": [0, 100]}),
    ]
    row3 = [
        series("Taux de surcharge par heure de trace", "echarts_timeseries_line", ["surcharge_cpu", "surcharge_mem"]),
        series("Machines saturées par heure de trace", "echarts_timeseries_bar",
               ["machines_cpu_saturees", "machines_mem_saturees"], {"y_axis_format": ",d"}),
    ]

    by_hour = chart(api, "CPU et mémoire par heure du jour", "echarts_timeseries_bar", cube, {
        **cube_bar_common, "x_axis": "hour_of_day", "adhoc_filters": [grain("hour_of_day")],
        "metrics": ["cube_cpu_moyen", "cube_cpu_p95", "cube_mem_moyenne", "cube_mem_p95"],
        "x_axis_sort": "hour_of_day", "x_axis_sort_asc": True, "x_axis_title": "Heure du jour (0-23)",
        "x_axis_title_margin": 30, "y_axis_bounds": [0, 100],
    })
    rate_by_hour = chart(api, "Taux de surcharge par heure du jour", "echarts_timeseries_bar", cube, {
        **cube_bar_common, "x_axis": "hour_of_day", "adhoc_filters": [grain("hour_of_day")],
        "metrics": ["cube_surcharge_cpu", "cube_surcharge_mem"],
        "x_axis_sort": "hour_of_day", "x_axis_sort_asc": True, "x_axis_title": "Heure du jour (0-23)",
        "x_axis_title_margin": 30,
    })
    row4 = [(by_hour, "CPU et mémoire par heure du jour", 7, 50),
            (rate_by_hour, "Taux de surcharge par heure du jour", 5, 50)]

    heatmap = chart(api, "Surcharge CPU : jour de trace x heure du jour", "heatmap_v2", fact, {
        "x_axis": "hour_of_day", "groupby": "trace_day", "metric": "surcharge_cpu",
        "adhoc_filters": [], "row_limit": 10000, "time_range": "No filter",
        "linear_color_scheme": "superset_seq_1", "normalize_across": "heatmap", "value_bounds": [None, None],
        "y_axis_format": ".1f", "show_legend": True, "show_percentage": False, "show_values": True,
        "sort_x_axis": "alpha_asc", "sort_y_axis": "alpha_asc", "xscale_interval": -1, "yscale_interval": -1,
        "left_margin": "auto", "bottom_margin": "auto",
    })
    domains = chart(api, "Top 20 domaines de panne par surcharge CPU", "echarts_timeseries_bar", cube, {
        **cube_bar_common, "x_axis": "failure_domain_1", "adhoc_filters": [grain("failure_domain_1")],
        "metrics": ["cube_surcharge_cpu"], "row_limit": 20, "timeseries_limit_metric": "cube_surcharge_cpu",
        # Horizontal bars are drawn bottom-up: ascending order puts the highest at the top.
        "x_axis_sort": "cube_surcharge_cpu", "x_axis_sort_asc": True, "orientation": "horizontal",
        "show_value": True, "show_legend": False,
    })
    row5 = [(heatmap, "Surcharge CPU : jour de trace x heure du jour", 7, 50),
            (domains, "Top 20 domaines de panne par surcharge CPU", 5, 50)]

    table_columns = ["cube_machines", "cube_cpu_moyen", "cube_cpu_p95", "cube_mem_moyenne", "cube_mem_p95",
                     "cube_surcharge_cpu", "cube_surcharge_mem"]
    domain_table = chart(api, "Domaines de panne", "table", cube, {
        "query_mode": "aggregate", "groupby": ["failure_domain_1"], "metrics": table_columns,
        "adhoc_filters": [grain("failure_domain_1")], "timeseries_limit_metric": "cube_surcharge_cpu",
        "order_desc": True, "row_limit": 1000, "server_page_length": 20, "include_search": True,
        "show_cell_bars": True, "time_range": "No filter",
    })
    machine_table = chart(api, "Machines les plus en surcharge CPU", "table", cube, {
        "query_mode": "aggregate", "groupby": ["machine_id", "failure_domain_1", "failure_domain_2"],
        "metrics": table_columns[1:], "adhoc_filters": [grain("machine")],
        "timeseries_limit_metric": "cube_surcharge_cpu", "order_desc": True, "row_limit": 200,
        "server_page_length": 20, "include_search": True, "show_cell_bars": True, "time_range": "No filter",
    })
    row6 = [(domain_table, "Domaines de panne", 5, 60), (machine_table, "Machines les plus en surcharge CPU", 7, 60)]
    return [row1, row2, row3, row4, row5, row6]


def dashboard(api: Superset, rows: list[list[tuple[int, str, int, int]]]) -> int:
    position = {"DASHBOARD_VERSION_KEY": "v2",
                "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
                "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
                "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": DASHBOARD_TITLE}}}
    for r, row in enumerate(rows):
        row_id = f"ROW-{r}"
        position["GRID_ID"]["children"].append(row_id)
        position[row_id] = {"type": "ROW", "id": row_id, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                            "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for chart_id, name, width, height in row:
            key = f"CHART-{chart_id}"
            position[row_id]["children"].append(key)
            position[key] = {"type": "CHART", "id": key, "children": [], "parents": ["ROOT_ID", "GRID_ID", row_id],
                             "meta": {"chartId": chart_id, "width": width, "height": height, "sliceName": name}}
    payload = {"dashboard_title": DASHBOARD_TITLE, "slug": DASHBOARD_SLUG, "published": True,
               "position_json": json.dumps(position),
               "json_metadata": json.dumps({"color_scheme": "supersetColors", "refresh_frequency": 0,
                                            "cross_filters_enabled": True})}
    dashboard_id = api.upsert("dashboard", "slug", DASHBOARD_SLUG, payload)
    # Charts appear on a dashboard only once they list it.
    for row in rows:
        for chart_id, *_ in row:
            api._ok(api.http.put(f"{URL}/api/v1/chart/{chart_id}", json={"dashboards": [dashboard_id]}))
    return dashboard_id


def main() -> int:
    api = Superset()
    database_id = database(api)
    fact = dataset(api, database_id, "fact_usage_hourly", FACT_METRICS, "hour_ts")
    cube = dataset(api, database_id, "usage_cube", CUBE_METRICS, None)
    rows = charts(api, fact, cube)
    dashboard(api, rows)
    count = sum(len(row) for row in rows)
    print(f"OK: {count} graphiques. Ouvrir http://localhost:{os.environ.get('SUPERSET_PORT', '8088')}"
          f"/superset/dashboard/{DASHBOARD_SLUG}/")
    return 0


if __name__ == "__main__":
    sys.exit(main())
