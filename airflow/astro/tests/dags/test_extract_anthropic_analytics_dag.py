"""Behavioural assertions for the manual-only Anthropic Analytics loader DAG.

Loaded directly from the file path, matching the sibling DAG tests. The task callable is
exercised with its transport and Databricks boundaries patched, so these tests need no
Anthropic key, no warehouse and no metastore.
"""

import logging
from contextlib import contextmanager
from datetime import date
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


_DAG_FILE = str(Path(__file__).resolve().parents[2] / "dags" / "extract_anthropic_analytics.py")
with suppress_logging("airflow"):
    _BAG = DagBag(dag_folder=_DAG_FILE)
    _DAG = _BAG.dags.get("extract_anthropic_analytics")

VARIABLES = {
    "anthropic_analytics_api_key": "synthetic-key",
    "anthropic_landing_schema": "raw.anthropic",
    "anthropic_databricks_conn_id": "databricks_anthropic_loader",
}


def _callable(task_id):
    operator = _DAG.get_task(task_id)
    callable_ = getattr(operator, "python_callable", None)
    assert callable_ is not None, f"{task_id} has no python callable"
    return callable_


def _run_task(
    *,
    params=None,
    run_type="manual",
    run_id="manual__1",
    try_number=1,
    variables=None,
    make_session=None,
    connect=None,
    load=None,
):
    spies = {
        "connect": connect or MagicMock(),
        "session": MagicMock(),
        "make_session": make_session or MagicMock(),
        "load": load or MagicMock(return_value={"dry_run": False}),
    }
    if make_session is None:
        spies["make_session"].return_value = spies["session"]
    connection = MagicMock()
    if connect is None:
        spies["connect"].return_value = connection
    else:
        connection = connect.return_value
    values = dict(VARIABLES if variables is None else variables)

    context = {
        "params": params or {},
        "dag_run": Mock(run_id=run_id, run_type=run_type),
        "ti": Mock(try_number=try_number),
    }

    task = _callable("extract")
    with patch.dict(
        task.__globals__,
        {
            "connect_from_conn_id": spies["connect"],
            "make_session": spies["make_session"],
            "load_analytics_windows": spies["load"],
            "get_current_context": Mock(return_value=context),
            "Variable": MagicMock(get=Mock(side_effect=lambda name, **kw: values[name])),
        },
    ):
        result = task()
    return result, spies, connection


def test_dag_loads_without_import_errors():
    assert _DAG is not None, _BAG.import_errors
    assert _BAG.import_errors == {}


def test_manual_only_paused_bootstrap_and_retries():
    assert _DAG.schedule is None
    assert _DAG.is_paused_upon_creation is True
    assert _DAG.catchup is False
    assert _DAG.max_active_runs == 1
    assert _DAG.default_args.get("retries", 0) >= 2


def test_a_manual_run_uses_explicit_closed_bounds_and_the_attempt_id():
    result, spies, connection = _run_task(
        params={"start_date": "2026-10-01", "end_date": "2026-10-03", "dry_run": False},
        run_id="manual__2026-10-18T00:00:00+00:00",
        try_number=2,
    )

    assert result == {"dry_run": False}
    args = spies["load"].call_args
    assert args.args[4]["cost_report"] == (args.args[4]["users"][0], args.args[4]["users"][1])
    assert args.args[4]["cost_report"] == (date(2026, 10, 1), date(2026, 10, 3))
    assert args.args[3] == "manual__2026-10-18T00:00:00+00:00.2"
    assert args.args[2] == "raw.anthropic"
    assert args.kwargs["dry_run"] is False
    spies["connect"].assert_called_once_with("anthropic_databricks_conn_id")
    spies["make_session"].assert_called_once_with("synthetic-key")
    connection.close.assert_called_once()
    spies["session"].close.assert_called_once()


def test_a_manual_run_rejects_missing_or_open_bounds_before_fetching():
    for params in (
        {},
        {"start_date": "", "end_date": "2026-10-03"},
        {"start_date": "2026-10-03", "end_date": "2026-10-01"},
        {"start_date": "2026-10-01", "end_date": "2999-01-01"},
    ):
        with pytest.raises(ValueError):
            _run_task(params=params)


def test_a_scheduled_run_is_not_interpreted_as_a_manual_window():
    """This release has schedule=None, so no scheduled run can be started by airflow."""
    assert _DAG.schedule is None
    with pytest.raises(ValueError):
        _run_task(params={}, run_type="scheduled")


def test_a_dry_run_opens_no_connection_and_writes_nothing():
    payload = {"dry_run": True, "coverage": {}}
    result, spies, _ = _run_task(
        params={"start_date": "2026-10-01", "end_date": "2026-10-03", "dry_run": True},
        load=MagicMock(return_value=payload),
    )

    assert result == payload
    spies["connect"].assert_not_called()
    assert spies["load"].call_args.kwargs["dry_run"] is True
    spies["session"].close.assert_called_once()


def test_a_missing_api_key_still_closes_an_opened_connection():
    connection = MagicMock()
    connect = MagicMock(return_value=connection)
    make_session = MagicMock(side_effect=RuntimeError("missing key"))

    with pytest.raises(RuntimeError, match="missing key"):
        _run_task(
            params={"start_date": "2026-10-01", "end_date": "2026-10-03"},
            make_session=make_session,
            connect=connect,
        )

    connect.assert_called_once_with("anthropic_databricks_conn_id")
    connection.close.assert_called_once()


def test_a_failed_connection_never_opens_a_session():
    connect = MagicMock(side_effect=RuntimeError("warehouse unavailable"))
    make_session = MagicMock()

    with pytest.raises(RuntimeError, match="warehouse unavailable"):
        _run_task(
            params={"start_date": "2026-10-01", "end_date": "2026-10-03"},
            connect=connect,
            make_session=make_session,
        )

    make_session.assert_not_called()


def test_a_session_closes_when_the_load_raises():
    session = MagicMock()
    make_session = MagicMock(return_value=session)
    load = MagicMock(side_effect=RuntimeError("boom"))

    with pytest.raises(RuntimeError, match="boom"):
        _run_task(
            params={"start_date": "2026-10-01", "end_date": "2026-10-03"},
            make_session=make_session,
            load=load,
        )

    session.close.assert_called_once()
