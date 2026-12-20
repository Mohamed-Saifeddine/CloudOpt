"""CloudOpt batch pipeline: Bronze -> Silver -> quality -> Gold -> PostgreSQL -> ML.

Each task runs one script of ``src/pipelines`` in a fresh container of the CloudOpt Spark
image (``cloudopt/spark``), on the Compose network, with the repository mounted on
/workspace: the same code, image and settings as ``docker compose exec notebook python
...``. Airflow only orchestrates; it needs no Spark or Java of its own.

    bronze_ingest -> build_silver -> check_silver_quality -> build_gold -> load_gold_postgres
        -> prepare_training_sample -> train_compare_models -> evaluate_test -> promote_champion

* The quality gate: ``check_silver_quality`` (Great Expectations + contracts) exits 1 when
  Silver breaks a rule, and nothing downstream runs.
* Every step can be switched off when the run is triggered (``run_bronze``, ...): a
  switched-off step ends *skipped* and the next ones still run (trigger rule
  ``none_failed``). Bronze is off by default: it needs the raw trace downloaded in
  data/raw (scripts/download_alibaba_trace.py).
* ``round`` names the training round of config/modeling.yaml (default ``r2``). Its model
  gets ``@<round>``; ``promote_champion`` moves ``@champion`` to it only if it beats the
  current champion on validation.
* One task at a time, one run at a time: each Spark job takes most of Docker's memory.

Setup: docker compose --profile batch up -d. The scheduler reaches Docker through the
mounted socket and needs the repository's path on the host (CLOUDOPT_HOST_PROJECT_DIR,
set by docker-compose.yml to the folder ``docker compose`` runs in).
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import DAG, Param
from docker.types import Mount

IMAGE = os.environ.get("CLOUDOPT_TASK_IMAGE", "cloudopt/spark:4.2.0-delta4.5.0")
HOST_PROJECT_DIR = os.environ.get("CLOUDOPT_HOST_PROJECT_DIR", "/workspace")
NETWORK = os.environ.get("CLOUDOPT_DOCKER_NETWORK", "cloudopt_default")
MEM_LIMIT = os.environ.get("CLOUDOPT_TASK_MEM_LIMIT", "8g")
SKIP = 99  # exit code of a step switched off: the task ends skipped

TASK_ENV = {
    "MINIO_ENDPOINT": "http://minio:9000",
    "AWS_REGION": "us-east-1",
    "MLFLOW_TRACKING_URI": "http://mlflow:5000",
    "CLOUDOPT_DB_URL": "jdbc:postgresql://postgres:5432/cloudopt",
    "CLOUDOPT_DB_USER": "cloudopt",
    "CLOUDOPT_SPARK_MASTER": os.environ.get("CLOUDOPT_TASK_SPARK_MASTER", "local[4]"),
    "CLOUDOPT_SPARK_DRIVER_MEMORY": os.environ.get("CLOUDOPT_TASK_SPARK_DRIVER_MEMORY", "6g"),
    "PYSPARK_PYTHON": "python3",
    "PYSPARK_DRIVER_PYTHON": "python3",
    "GIT_PYTHON_REFRESH": "quiet",
}
# Secrets go through private_environment: never rendered in the Airflow UI.
TASK_SECRETS = {
    name: os.environ.get(name, "")
    for name in ("MINIO_ROOT_USER", "MINIO_ROOT_PASSWORD", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY",
                 "CLOUDOPT_DB_PASSWORD")
}

# task id -> (switch param, command). Commands are Jinja templates.
STEPS = [
    ("bronze_ingest", "run_bronze", "python src/pipelines/bronze_ingest.py"),
    ("build_silver", "run_silver", "python src/pipelines/03_build_silver.py"),
    ("check_silver_quality", "run_quality", "python src/pipelines/03b_check_silver_quality.py"),
    ("build_gold", "run_gold", "python src/pipelines/04_build_gold.py"),
    ("load_gold_postgres", "run_load_postgres", "python src/pipelines/04b_load_gold_postgres.py"),
    ("prepare_training_sample", "run_ml",
     "python src/pipelines/05a_prepare_training_sample.py --round {{ params.round }}"),
    ("train_compare_models", "run_ml",
     "python src/pipelines/05_train_compare_models.py --round {{ params.round }}"),
    ("evaluate_test", "run_ml",
     "python src/pipelines/05b_evaluate_test.py --round {{ params.round }} --if-needed"),
    ("promote_champion", "run_promotion",
     "python src/pipelines/05c_promote_champion.py --round {{ params.round }}"),
]


def switched(param: str, command: str) -> list[str]:
    """``sh -c``: exit SKIP when the step is off, otherwise run the step."""
    return ["sh", "-c", f'if [ "{{{{ params.{param} }}}}" != "True" ]; then echo "step off ({param})"; '
                        f"exit {SKIP}; fi; exec {command}"]


with DAG(
    dag_id="cloudopt_pipeline",
    description="Bronze -> Silver -> quality -> Gold -> PostgreSQL -> ML (training, test, champion)",
    schedule=None,  # the trace is a fixed dataset: runs are triggered by hand or by the API
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["cloudopt", "spark", "delta", "mlflow"],
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2), "owner": "cloudopt"},
    params={
        "run_bronze": Param(False, type="boolean", description="ingest data/raw into Bronze (raw trace needed)"),
        "run_silver": Param(True, type="boolean"),
        "run_quality": Param(True, type="boolean", description="quality gate (Great Expectations + contracts)"),
        "run_gold": Param(True, type="boolean"),
        "run_load_postgres": Param(True, type="boolean", description="Gold analytics -> PostgreSQL (dashboards)"),
        "run_ml": Param(True, type="boolean", description="sample, training, comparison and test evaluation"),
        "run_promotion": Param(True, type="boolean", description="@champion to the round's model if better"),
        "round": Param("r2", type="string", description="training round of config/modeling.yaml"),
    },
    doc_md=__doc__,
) as dag:
    previous = None
    for task_id, param, command in STEPS:
        task = DockerOperator(
            task_id=task_id,
            image=IMAGE,
            command=switched(param, command),
            working_dir="/workspace",
            mounts=[Mount(source=HOST_PROJECT_DIR, target="/workspace", type="bind")],
            mount_tmp_dir=False,
            network_mode=NETWORK,
            environment=TASK_ENV,
            private_environment=TASK_SECRETS,
            mem_limit=MEM_LIMIT,
            auto_remove="success",
            docker_url="unix://var/run/docker.sock",
            skip_on_exit_code=SKIP,
            trigger_rule="none_failed",
            execution_timeout=timedelta(hours=4),
        )
        if previous is not None:
            previous >> task
        previous = task
