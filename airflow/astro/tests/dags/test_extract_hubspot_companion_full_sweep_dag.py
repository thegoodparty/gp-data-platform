"""Behavioural assertions for the weekly full-sweep trigger DAG.

Loaded from the file path directly rather than the configured dags_folder, matching the
sibling companion DAG tests. What is worth pinning here is that it targets the right DAG,
carries the param that makes the run a full sweep, and deploys paused: a deploy must not
start it before the loader's connection and Variables exist.
"""

from pathlib import Path

import pytest

DagBag = pytest.importorskip("airflow.models").DagBag

_DAG_FILE = str(Path(__file__).resolve().parents[2] / "dags" / "extract_hubspot_companion_full_sweep.py")
_DAG = DagBag(dag_folder=_DAG_FILE).dags.get("extract_hubspot_companion_full_sweep")


def test_dag_loads():
    assert _DAG is not None, f"extract_hubspot_companion_full_sweep failed to load from {_DAG_FILE}"


def test_it_deploys_paused():
    assert _DAG.is_paused_upon_creation is True
    assert _DAG.max_active_runs == 1


def test_it_runs_weekly_on_sunday_before_the_build():
    # Sunday 11:00, after that morning's pipeline and before the 12:02 build.
    assert _DAG.timetable.expression == "0 11 * * 0"


def test_it_triggers_the_companion_dag_with_a_full_sweep():
    task = _DAG.get_task("trigger_full_sweep")
    assert task.trigger_dag_id == "extract_hubspot_companion"
    assert task.conf == {"full_sweep": True, "activities": []}


def test_it_does_not_wait_for_the_target():
    """The sweep's outcome is the target run's; blocking here would report a failed sweep as a
    failed trigger, which is a different alert."""
    assert _DAG.get_task("trigger_full_sweep").wait_for_completion is False
