"""Behavioural assertions for the feedback submissions DAG.

Loaded from the file path directly rather than the configured dags_folder, matching the sibling
companion DAG tests. What is worth pinning is the schedule, the paused-on-creation deploy, one active
run at a time, and that the task builds the config from the loader's own Variable rather than
borrowing the shared connection.
"""

from pathlib import Path

import pytest

DagBag = pytest.importorskip("airflow.models").DagBag

_DAG_FILE = str(Path(__file__).resolve().parents[2] / "dags" / "extract_hubspot_feedback_submissions.py")
_DAG = DagBag(dag_folder=_DAG_FILE).dags.get("extract_hubspot_feedback_submissions")


def test_dag_loads():
    assert _DAG is not None, f"extract_hubspot_feedback_submissions failed to load from {_DAG_FILE}"


def test_it_deploys_paused():
    """A deploy must not start this before the loader's connection and Variables exist."""
    assert _DAG.is_paused_upon_creation is True
    assert _DAG.max_active_runs == 1


def test_it_sits_between_the_companion_run_and_the_build():
    """11:45 and 23:45, the Office Holders slot.

    After the activity DAG at 11:30/23:30 and before the 12:02/00:02 builds, so dbt reads the same
    cycle's submissions. Sharing the minute with Office Holders is deliberate and cheap: both are
    small reads, well under HubSpot's per-key burst limit.
    """
    assert _DAG.timetable.expression == "45 11,23 * * *"


def test_it_has_one_task():
    assert [t.task_id for t in _DAG.tasks] == ["extract"]


def test_it_reads_the_loader_token_and_landing_schema_variables():
    """The token is read at task runtime so it never reaches a rendered DAG field."""
    source = Path(_DAG_FILE).read_text()
    assert 'TOKEN_VARIABLE = "hubspot_companion_loader_token"' in source
    assert 'LANDING_SCHEMA_VARIABLE = "hubspot_companion_landing_schema"' in source


def test_it_uses_the_loaders_own_connection_and_never_the_shared_one():
    """The shared `databricks_conn_id` resolves to the airflow principal, which must not write raw."""
    source = Path(_DAG_FILE).read_text()
    assert 'CONNECTION_VARIABLE = "hubspot_companion_databricks_conn_id"' in source
    assert "connect_from_conn_id(CONNECTION_VARIABLE)" in source
    assert "connect_from_conn_id()" not in source
