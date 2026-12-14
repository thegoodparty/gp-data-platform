"""Structure and wiring of the sync_election_api DAG on VpcEcsTaskOperator."""

import itertools
import logging
import sys
from pathlib import Path
from unittest.mock import patch

import pytest
from airflow.models import DagBag
from include.custom_functions.election_api_tables import TABLES
from include.operators.vpc_ecs import VpcEcsTaskOperator

_DAG_FILE = Path(__file__).resolve().parents[2] / "dags" / "sync_election_api.py"
logging.getLogger("airflow").disabled = True
_DAG = DagBag(dag_folder=str(_DAG_FILE)).dags.get("sync_election_api")
logging.getLogger("airflow").disabled = False
assert _DAG is not None, f"sync_election_api failed to load from {_DAG_FILE}"

STEPS = ("build_staging", "load_staging", "build_indexes_and_fk", "quality_checks")


def _task(task_id):
    return _DAG.get_task(task_id)


def test_task_count():
    assert len(_DAG.tasks) == 16 * 4 + 3


def test_every_step_is_a_vpc_ecs_task():
    for table in TABLES:
        for step in STEPS:
            assert isinstance(_task(f"{table.group_id}.{step}"), VpcEcsTaskOperator)
    for task_id in ("swap", "drop_old"):
        assert isinstance(_task(task_id), VpcEcsTaskOperator)
    assert not isinstance(_task("cutover_enabled"), VpcEcsTaskOperator)


def test_each_step_runs_its_own_cli_step():
    t = _task("district.load_staging")
    command = t.overrides["containerOverrides"][0]["command"]
    assert command == ["load-staging", "--table", "district"]
    assert _task("swap").overrides["containerOverrides"][0]["command"] == ["swap"]
    assert _task("drop_old").overrides["containerOverrides"][0]["command"] == ["drop-old"]


def test_fk_parent_edges_are_kept():
    for table in TABLES:
        child = _task(f"{table.group_id}.build_indexes_and_fk")
        for parent in table.parents:
            assert f"{parent}.build_indexes_and_fk" in child.upstream_task_ids


def test_steps_run_in_order_within_a_group():
    for table in TABLES:
        for before, after in itertools.pairwise(STEPS):
            assert f"{table.group_id}.{before}" in _task(f"{table.group_id}.{after}").upstream_task_ids


def test_counts_flow_through_xcom():
    def command(task_id):
        return " ".join(_task(task_id).overrides["containerOverrides"][0]["command"])

    assert "xcom_pull(task_ids='district.load_staging')" in command("district.build_indexes_and_fk")
    assert "xcom_pull(task_ids='district.build_indexes_and_fk')" in command("district.quality_checks")


def test_swap_is_gated():
    gate = _task("cutover_enabled")
    assert "cutover_enabled" in _task("swap").upstream_task_ids
    assert "swap" in _task("drop_old").upstream_task_ids
    for table in TABLES:
        assert f"{table.group_id}.quality_checks" in gate.upstream_task_ids


@pytest.mark.parametrize(("value", "expected"), [(None, False), ("false", False), ("TRUE", True)])
def test_rehearsal_skips_swap_and_drop(value, expected):
    module = sys.modules[_task("cutover_enabled").python_callable.__module__]

    def get(name, default=None):
        return default if value is None else value

    with patch.object(module.Variable, "get", side_effect=get):
        assert _task("cutover_enabled").python_callable() is expected


def test_every_step_runs_the_image_built_from_this_code():
    from include.vpc_jobs.image_tag import image_tag

    for t in _DAG.tasks:
        if isinstance(t, VpcEcsTaskOperator):
            assert t.image_tag == image_tag(), t.task_id
            assert t.environment["ELECTION_API_CODE_FINGERPRINT"] == t.image_tag, t.task_id


def test_no_task_uses_the_old_load_queue():
    assert all(t.queue != "election-api-sync" for t in _DAG.tasks)


def test_run_settings_reach_every_step():
    env = _task("district.load_staging").environment
    assert env["AIRFLOW_VAR_DATABRICKS_CATALOG"] == "{{ var.value.databricks_catalog }}"
    assert "election_api_source_schema" in env["AIRFLOW_VAR_ELECTION_API_SOURCE_SCHEMA"]
    assert "databricks_scopes" in env["AIRFLOW_VAR_DATABRICKS_SCOPES"]


def test_schedule_and_failure_guard_unchanged():
    assert _DAG.max_active_runs == 1
    assert _DAG.max_consecutive_failed_dag_runs == 5
    assert _DAG.catchup is False


def test_every_step_carries_the_dags_code_fingerprint():
    from include.custom_functions.election_api_steps import FINGERPRINT_ENV, code_fingerprint

    for t in _DAG.tasks:
        if isinstance(t, VpcEcsTaskOperator):
            assert t.environment[FINGERPRINT_ENV] == code_fingerprint(), t.task_id


def test_staging_builds_run_one_at_a_time():
    """Each build drops its old staging table CASCADE, which locks the sibling
    staging tables holding FKs to it; run in parallel, two drops deadlock. The
    builds are chained, so no two can ever be running at once."""
    builds = [f"{t.group_id}.build_staging" for t in TABLES]
    for before, after in itertools.pairwise(builds):
        assert before in _task(after).upstream_task_ids, (before, after)


def test_each_load_waits_only_for_its_own_build():
    """Serialising the builds must not serialise the loads behind them."""
    for table in TABLES:
        load = _task(f"{table.group_id}.load_staging")
        assert load.upstream_task_ids == {f"{table.group_id}.build_staging"}


def test_every_step_knows_its_run_and_the_override():
    """The one-time id-overlap override is matched against the run id, so every
    step must receive both."""
    for t in _DAG.tasks:
        if isinstance(t, VpcEcsTaskOperator):
            assert t.environment["ELECTION_API_RUN_ID"] == "{{ run_id }}", t.task_id
            assert "election_api_skip_id_overlap" in t.environment["AIRFLOW_VAR_ELECTION_API_SKIP_ID_OVERLAP"]
