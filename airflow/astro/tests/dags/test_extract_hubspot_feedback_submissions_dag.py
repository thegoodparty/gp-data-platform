"""Behavioural assertions for the feedback submissions DAG.

Loaded from the file path directly rather than the configured dags_folder, matching the sibling
companion DAG tests. These call the task callable rather than reading the DAG file as text: a
source-grep test passes just as happily against a DAG that does nothing, and the first version of this
file made exactly that mistake.
"""

import logging
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch

import pytest

DagBag = pytest.importorskip("airflow.models").DagBag


@contextmanager
def suppress_logging(namespace):
    logger = logging.getLogger(namespace)
    old_value = logger.disabled
    logger.disabled = True
    try:
        yield
    finally:
        logger.disabled = old_value


_DAG_FILE = str(Path(__file__).resolve().parents[2] / "dags" / "extract_hubspot_feedback_submissions.py")
with suppress_logging("airflow"):
    _DAG = DagBag(dag_folder=_DAG_FILE).dags.get("extract_hubspot_feedback_submissions")


def _callable(task_id):
    """A task's callable, which resolves names in the DAG module's own globals."""
    operator = _DAG.get_task(task_id)
    callable_ = getattr(operator, "python_callable", None)
    assert callable_ is not None, f"{task_id} has no python callable"
    return callable_


def _variables(**overrides):
    values = {
        "hubspot_companion_loader_token": "tok",
        "hubspot_companion_landing_schema": "raw.hubspot",
        "hubspot_companion_databricks_conn_id": "databricks_hubspot_loader",
    }
    values.update(overrides)
    return MagicMock(get=Mock(side_effect=lambda name, **kw: values[name]))


def _context(dry_run=False, run_id="scheduled__1", try_number=1):
    return Mock(
        return_value={
            "params": {"dry_run": dry_run},
            "dag_run": Mock(run_id=run_id),
            "ti": Mock(try_number=try_number),
        }
    )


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


def test_the_task_builds_the_config_from_the_loader_variables():
    """The task body, not the source text: this asserts the values the loader actually receives.

    A source grep would pass against a DAG that read the Variables and then ignored them.
    """
    extract = _callable("extract")
    globals_ = extract.__globals__
    captured = {}

    def fake_extract(connection, session, config):
        captured.update({"connection": connection, "session": session, "config": config})
        return {"records": 0}

    connection = MagicMock()
    session = MagicMock()

    with (
        patch.dict(
            globals_,
            {
                "connect_from_conn_id": MagicMock(return_value=connection),
                "make_session": MagicMock(return_value=session),
                "extract_feedback_submissions": fake_extract,
                "Variable": _variables(),
                "get_current_context": _context(run_id="scheduled__1", try_number=2),
            },
        ),
    ):
        extract()

    config = captured["config"]
    assert config.token == "tok"
    # Catalog and schema separately: one dotted value would be rejected by identifier validation.
    assert (config.catalog, config.schema) == ("raw", "hubspot")
    assert config.run_id == "scheduled__1.2", "the run id identifies one attempt, not one dag run"
    assert config.dry_run is False
    connection.close.assert_called_once()
    session.close.assert_called_once()


def test_the_task_uses_the_loaders_own_connection():
    """The shared `databricks_conn_id` resolves to the airflow principal, which must not write raw."""
    extract = _callable("extract")
    globals_ = extract.__globals__
    connect = MagicMock(return_value=MagicMock())

    with (
        patch.dict(
            globals_,
            {
                "connect_from_conn_id": connect,
                "make_session": MagicMock(return_value=MagicMock()),
                "extract_feedback_submissions": MagicMock(return_value={}),
                "Variable": _variables(),
                "get_current_context": _context(),
            },
        ),
    ):
        extract()

    connect.assert_called_once_with("hubspot_companion_databricks_conn_id")


def test_a_dry_run_opens_no_connection_and_writes_nothing():
    """The point of a dry run is to see the sweep's counts without a warehouse write."""
    extract = _callable("extract")
    globals_ = extract.__globals__
    connect = MagicMock()
    session = MagicMock()
    captured = {}

    def fake_extract(connection, session_, config):
        captured["connection"] = connection
        captured["config"] = config
        return {"dry_run": True}

    with (
        patch.dict(
            globals_,
            {
                "connect_from_conn_id": connect,
                "make_session": MagicMock(return_value=session),
                "extract_feedback_submissions": fake_extract,
                "Variable": _variables(),
                "get_current_context": _context(dry_run=True, run_id="manual__1"),
            },
        ),
    ):
        extract()

    connect.assert_not_called()
    # The flag has to reach the loader, not just skip the connection: a dry run that reached the
    # loader with dry_run=False would write a snapshot.
    assert captured["connection"] is None
    assert captured["config"].dry_run is True
    session.close.assert_called_once()


def test_the_session_and_connection_are_closed_when_the_extraction_raises():
    """A failed sweep must not leak the session or the warehouse connection into the worker."""
    extract = _callable("extract")
    globals_ = extract.__globals__
    connection = MagicMock()
    session = MagicMock()

    with (
        patch.dict(
            globals_,
            {
                "connect_from_conn_id": MagicMock(return_value=connection),
                "make_session": MagicMock(return_value=session),
                "extract_feedback_submissions": MagicMock(side_effect=RuntimeError("sweep failed")),
                "Variable": _variables(),
                "get_current_context": _context(),
            },
        ),
        pytest.raises(RuntimeError, match="sweep failed"),
    ):
        extract()

    connection.close.assert_called_once()
    session.close.assert_called_once()


def test_the_loader_reads_one_location_variable():
    """The companion tables live beside Lakeflow's in `raw`, so the loader cannot use the shared
    `databricks_catalog` Variable. One `catalog.schema` Variable rather than a pair, so an
    environment cannot be half-pointed at production."""
    source = Path(_DAG_FILE).read_text()

    assert 'LANDING_SCHEMA_VARIABLE = "hubspot_companion_landing_schema"' in source
    assert 'Variable.get("databricks_catalog")' not in source
