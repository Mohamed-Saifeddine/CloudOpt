"""Generate docker/grafana/provisioning/dashboards/json/cloudopt_live.json (Grafana « CloudOpt Live »).

    python3 scripts/generate_grafana_live_dashboard.py
"""
import json
DS = {"type": "grafana-postgresql-datasource", "uid": "cloudopt-postgres"}
panels, pid = [], [0]
def nid():
    pid[0] += 1; return pid[0]
def target(sql, fmt="table", ref="A"):
    return {"refId": ref, "datasource": DS, "editorMode": "code", "format": fmt, "rawQuery": True, "rawSql": sql}
def row(title, y):
    panels.append({"type": "row", "title": title, "id": nid(), "collapsed": False,
                   "gridPos": {"h": 1, "w": 24, "x": 0, "y": y}, "panels": []})
def stat(title, sql, x, y, w=4, unit="short", decimals=0, desc="", color="blue", steps=None, text=False):
    panels.append({"type": "stat", "title": title, "id": nid(), "description": desc, "datasource": DS,
        "gridPos": {"h": 4, "w": w, "x": x, "y": y}, "targets": [target(sql)],
        "fieldConfig": {"defaults": {"unit": unit, "decimals": decimals, "color": {"mode": "thresholds"},
            "thresholds": {"mode": "absolute", "steps": steps or [{"color": color, "value": None}]}}, "overrides": []},
        "options": {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "/.*/" if text else "", "values": False},
                    "colorMode": "value", "graphMode": "none", "textMode": "value", "justifyMode": "center", "orientation": "auto"}})
def ts(title, sqls, x, y, w=12, h=8, unit="short", desc="", draw="line", overrides=None):
    panels.append({"type": "timeseries", "title": title, "id": nid(), "description": desc, "datasource": DS,
        "gridPos": {"h": h, "w": w, "x": x, "y": y},
        "targets": [target(s, "time_series", chr(65 + i)) for i, s in enumerate(sqls)],
        "fieldConfig": {"defaults": {"unit": unit, "custom": {"drawStyle": draw, "lineWidth": 1, "fillOpacity": 10 if draw == "line" else 80,
            "showPoints": "never", "spanNulls": False}}, "overrides": overrides or []},
        "options": {"legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
                    "tooltip": {"mode": "multi", "sort": "none"}}})
def table(title, sql, x, y, w=12, h=9, desc="", overrides=None):
    panels.append({"type": "table", "title": title, "id": nid(), "description": desc, "datasource": DS,
        "gridPos": {"h": h, "w": w, "x": x, "y": y}, "targets": [target(sql)],
        "fieldConfig": {"defaults": {}, "overrides": overrides or []},
        "options": {"showHeader": True, "cellHeight": "sm"}})

row("Flux en direct (Kafka -> Spark Structured Streaming -> PostgreSQL)", 0)
stat("Mesures notées", "SELECT count(*) FROM live.predictions WHERE $__timeFilter(event_ts)", 0, 1, desc="Lignes de live.predictions dans la période.")
stat("Machines suivies", "SELECT count(DISTINCT machine_id) FROM live.predictions WHERE $__timeFilter(event_ts)", 4, 1)
stat("Alertes ouvertes", "SELECT count(*) FROM live.alerts WHERE $__timeFilter(event_ts)", 8, 1, color="red",
     desc="Une alerte par épisode : une nouvelle alerte s'ouvre si la précédente prédiction positive de la machine date de plus de 5 min.")
stat("Latence Kafka -> PostgreSQL", "SELECT avg(mean_latency_seconds) FROM (SELECT mean_latency_seconds FROM live.stream_batches ORDER BY batch_id DESC LIMIT 5) t",
     12, 1, unit="s", decimals=1, desc="Moyenne des 5 derniers micro-batches : de l'horodatage Kafka à l'écriture.",
     steps=[{"color": "green", "value": None}, {"color": "orange", "value": 30}, {"color": "red", "value": 60}])
stat("Micro-batches", "SELECT count(*) FROM live.stream_batches", 16, 1)
stat("Modèle @champion", "SELECT 'v' || model_version FROM live.stream_batches ORDER BY batch_id DESC LIMIT 1", 20, 1, color="purple", text=True)

row("Prédictions dans le temps de trace", 5)
ts("Mesures notées et surcharges prédites (par minute de trace)", [
    "SELECT date_trunc('minute', event_ts) AS time, count(*) AS \"mesures notées\", sum(predicted_overload::int) AS \"surcharges prédites\" FROM live.predictions WHERE $__timeFilter(event_ts) GROUP BY 1 ORDER BY 1"],
    0, 6)
ts("Alertes ouvertes (par tranche de 5 min)", [
    "SELECT date_bin('5 minutes', event_ts, timestamp '1970-01-01') AS time, count(*) AS alertes FROM live.alerts WHERE $__timeFilter(event_ts) GROUP BY 1 ORDER BY 1"],
    12, 6, draw="bars")
ts("CPU moyen et probabilité moyenne de surcharge", [
    "SELECT date_trunc('minute', event_ts) AS time, avg(cpu_util_percent) AS \"CPU moyen (%)\", 100 * avg(overload_probability) FILTER (WHERE has_sufficient_history) AS \"probabilité moyenne (%)\" FROM live.predictions WHERE $__timeFilter(event_ts) GROUP BY 1 ORDER BY 1"],
    0, 14, unit="percent")
ts("Micro-batches : durée de traitement et latence", [
    "SELECT max_event_ts AS time, processing_seconds AS \"traitement (s)\", mean_latency_seconds AS \"latence moyenne (s)\", max_latency_seconds AS \"latence max (s)\" FROM live.stream_batches WHERE $__timeFilter(max_event_ts) ORDER BY 1"],
    12, 14, unit="s", desc="Axe : fin du batch en temps de trace.")

row("Alertes et machines à risque", 22)
table("Dernières alertes", "SELECT event_ts AS \"temps de trace\", machine_id AS machine, cpu_util_percent AS \"CPU %\", mem_util_percent AS \"mémoire %\", round(overload_probability::numeric, 3) AS probabilité, round(threshold::numeric, 2) AS seuil, scored_at AS \"notée à\" FROM live.alerts WHERE $__timeFilter(event_ts) ORDER BY event_time_s DESC LIMIT 100",
      0, 23)
table("Machines les plus à risque (dernière mesure)", "SELECT * FROM (SELECT DISTINCT ON (machine_id) machine_id AS machine, event_ts AS \"temps de trace\", cpu_util_percent AS \"CPU %\", cpu_max_5m AS \"CPU max 5 min\", round(overload_probability::numeric, 3) AS probabilité, predicted_overload AS alerte FROM live.predictions WHERE $__timeFilter(event_ts) AND has_sufficient_history ORDER BY machine_id, event_time_s DESC) t ORDER BY probabilité DESC LIMIT 30",
      12, 23, desc="Triez sur « probabilité ».")
ts("Machine $machine : CPU et probabilité", [
    "SELECT event_ts AS time, cpu_util_percent AS \"CPU (%)\", 100 * overload_probability AS \"probabilité (%)\", 100 * threshold AS \"seuil (%)\" FROM live.predictions WHERE machine_id = '$machine' AND $__timeFilter(event_ts) ORDER BY 1"],
    0, 32, w=24, unit="percent")

TRUTH = (
    "WITH s AS (SELECT event_ts, event_time_s, predicted_overload, has_sufficient_history, "
    "max(cpu_util_percent) OVER (PARTITION BY machine_id ORDER BY event_time_s RANGE BETWEEN 10 FOLLOWING AND 300 FOLLOWING) AS futur_cpu_max, "
    "max(event_time_s) OVER () AS dernier_t FROM live.predictions WHERE $__timeFilter(event_ts)) "
)
OK = "FROM s WHERE has_sufficient_history AND futur_cpu_max IS NOT NULL AND event_time_s <= dernier_t - 300"
PREC = "sum((predicted_overload AND futur_cpu_max >= 80)::int)::float / nullif(sum(predicted_overload::int), 0)"
REC = "sum((predicted_overload AND futur_cpu_max >= 80)::int)::float / nullif(sum((futur_cpu_max >= 80)::int), 0)"
DESC = ("Vérité connue 5 min après : pour chaque prédiction de plus de 5 min, le CPU de la machine a-t-il "
        "atteint 80 % dans les 5 minutes suivantes ? Lu dans le flux lui-même (live.predictions). "
        "Approximation de la cible Gold (qui exige aussi 90 % de mesures dans ces 5 minutes).")
row("Performance en direct (vérité connue 5 min plus tard)", 40)
stat("Précision glissante", TRUTH + "SELECT " + PREC + " " + OK, 0, 41, unit="percentunit", decimals=1, desc=DESC,
     steps=[{"color": "red", "value": None}, {"color": "orange", "value": 0.5}, {"color": "green", "value": 0.65}])
stat("Rappel glissant", TRUTH + "SELECT " + REC + " " + OK, 4, 41, unit="percentunit", decimals=1, desc=DESC,
     steps=[{"color": "red", "value": None}, {"color": "orange", "value": 0.5}, {"color": "green", "value": 0.75}])
stat("Prédictions déjà vérifiables", TRUTH + "SELECT count(*) " + OK, 0, 45, w=8, desc=DESC)
ts("Précision et rappel par tranche de 10 min de trace", [
    TRUTH + "SELECT date_bin('10 minutes', event_ts, timestamp '1970-01-01') AS time, " + PREC + " AS \"précision\", "
    + REC + " AS \"rappel\" " + OK + " GROUP BY 1 ORDER BY 1"], 8, 41, w=16, h=8, unit="percentunit", desc=DESC)

row("Contrôle après rejeu (06d_evaluate_stream.py)", 49)
stat("Précision (streaming)", "SELECT precision FROM live.stream_evaluation", 0, 50, unit="percentunit", decimals=1)
stat("Rappel (streaming)", "SELECT recall FROM live.stream_evaluation", 4, 50, unit="percentunit", decimals=1)
stat("F1 (streaming)", "SELECT f1 FROM live.stream_evaluation", 8, 50, unit="percentunit", decimals=1)
stat("Alertes suivies d'une surcharge", "SELECT alert_precision FROM live.stream_evaluation", 12, 50, unit="percentunit", decimals=1)
stat("Parité streaming = batch", "SELECT CASE WHEN parity_passed THEN 'OK' ELSE 'ÉCHEC' END FROM live.stream_evaluation", 16, 50, color="green", text=True)
stat("Évalué à", "SELECT to_char(evaluated_at, 'DD/MM HH24:MI') FROM live.stream_evaluation", 20, 50, text=True)

dash = {"uid": "cloudopt-live", "title": "CloudOpt Live : prédiction de surcharge en temps réel",
    "description": "Tables live.* écrites par 06c_stream_predict.py. Temps de trace : 1970-01-01 = jour 0 ; le rejeu porte sur le jour 7 (1970-01-08).",
    "tags": ["cloudopt", "live", "kafka"], "timezone": "utc", "editable": True, "graphTooltip": 1, "refresh": "10s",
    "schemaVersion": 41, "version": 1, "time": {"from": "1970-01-08T00:00:00.000Z", "to": "1970-01-08T06:00:00.000Z"},
    "timepicker": {"refresh_intervals": ["5s", "10s", "30s", "1m"]},
    "templating": {"list": [{"name": "machine", "label": "Machine (alertées d'abord)", "type": "query", "datasource": DS,
        "query": "SELECT machine_id FROM live.predictions GROUP BY machine_id ORDER BY count(*) FILTER (WHERE predicted_overload) DESC, machine_id",
        "definition": "SELECT machine_id FROM live.predictions GROUP BY machine_id ORDER BY count(*) FILTER (WHERE predicted_overload) DESC, machine_id",
        "multi": False, "includeAll": False, "refresh": 2, "sort": 0, "current": {}}]},
    "annotations": {"list": []}, "links": [], "panels": panels}
json.dump(dash, open("docker/grafana/provisioning/dashboards/json/cloudopt_live.json", "w"), indent=1, ensure_ascii=False)
print(len(panels), "panels")
