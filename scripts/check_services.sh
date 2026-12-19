#!/usr/bin/env bash
# Print the HTTP status of each CloudOpt web interface from the host.
# Services whose profile is not running show "down".
set -u

check() {
  local name="$1" url="$2" code
  code=$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 "$url")
  if [[ "$code" =~ ^(200|302|401)$ ]]; then status="up"; else status="down"; fi
  printf '%-16s %-5s %-4s %s\n' "$name" "$status" "$code" "$url"
}

check "JupyterLab"     "http://localhost:${JUPYTER_PORT:-8888}/api"
check "MinIO API"      "http://localhost:${MINIO_API_PORT:-9100}/minio/health/live"
check "MinIO console"  "http://localhost:${MINIO_CONSOLE_PORT:-9101}/"
check "MLflow"         "http://localhost:${MLFLOW_HOST_PORT:-5001}/health"
check "Spark master"   "http://localhost:${SPARK_MASTER_UI_PORT:-8081}/"
check "Spark worker"   "http://localhost:${SPARK_WORKER_UI_PORT:-8082}/"
check "Airflow"        "http://localhost:${AIRFLOW_PORT:-8080}/api/v2/monitor/health"
check "Kafka Connect"  "http://localhost:${KAFKA_CONNECT_PORT:-8083}/connector-plugins"
check "Kafka UI"       "http://localhost:${KAFKA_UI_PORT:-8085}/"
check "Superset"       "http://localhost:${SUPERSET_PORT:-8088}/health"
check "Grafana"        "http://localhost:${GRAFANA_PORT:-3000}/api/health"
