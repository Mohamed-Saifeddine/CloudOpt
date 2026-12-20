"""The Airflow DAG imports cleanly and chains the pipeline steps in order (CI job airflow-dag)."""

from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("airflow")
pytest.importorskip("airflow.providers.docker")

from airflow.models import DagBag  # noqa: E402

DAGS = Path(__file__).resolve().parents[1] / "airflow/dags"
ORDER = [
    "bronze_ingest", "build_silver", "check_silver_quality", "build_gold", "load_gold_postgres",
    "prepare_training_sample", "train_compare_models", "evaluate_test", "promote_champion",
]


@pytest.fixture(scope="module")
def dag():
    bag = DagBag(dag_folder=str(DAGS))
    assert not bag.import_errors, bag.import_errors
    return bag.get_dag("cloudopt_pipeline")


def test_dag_is_a_chain_in_pipeline_order(dag):
    assert dag is not None
    assert [t.task_id for t in dag.topological_sort()] == ORDER
    for upstream, downstream in zip(ORDER, ORDER[1:]):
        assert dag.get_task(downstream).upstream_task_ids == {upstream}


def test_one_task_at_a_time_and_quality_gate(dag):
    assert dag.max_active_runs == 1 and dag.max_active_tasks == 1
    for task in dag.tasks:
        # A switched-off step is skipped, the next ones still run; a failure stops them.
        assert task.trigger_rule == "none_failed"
        assert task.skip_on_exit_code == [99] or task.skip_on_exit_code == {99} or task.skip_on_exit_code == 99


def test_commands_name_existing_scripts(dag):
    root = DAGS.parents[1]
    for task in dag.tasks:
        script = next(part for part in task.command[2].split() if part.startswith("src/pipelines/"))
        assert (root / script).exists(), script
    assert dag.params["run_bronze"] is False
    assert dag.params["round"] == "r2"
