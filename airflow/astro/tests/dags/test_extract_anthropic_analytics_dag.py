"""Behavioural assertions for the scheduled Anthropic Analytics loader DAG.

Loaded directly from the file path, matching the sibling DAG tests. The task callable is
exercised with its transport and Databricks boundaries patched, so these tests need no
Anthropic key, no warehouse and no metastore.
"""

import logging
from contextlib import contextmanager
from datetime import UTC, date, datetime
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch

import airflow.timetables.trigger as trigger_timetable
import pytest
from airflow.serialization.encoders import coerce_to_core_timetable
from airflow.timetables.base import TimeRestriction
from include.custom_functions.anthropic_analytics import FEEDS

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
    data_interval_end=None,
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
        "dag_run": Mock(run_id=run_id, run_type=run_type, data_interval_end=data_interval_end),
        "ti": Mock(try_number=try_number),
        "data_interval_end": data_interval_end,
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


def test_daily_paused_schedule_and_retries():
    assert _DAG.timetable.expression == "0 20 * * *"
    assert _DAG.is_paused_upon_creation is True
    assert _DAG.catchup is False
    assert _DAG.max_active_runs == 1
    assert _DAG.default_args.get("retries", 0) >= 2


def test_a_scheduled_run_uses_the_timetable_data_interval_end_and_per_feed_lookback(monkeypatch):
    fixed_now = datetime(2026, 10, 3, 20, 5, tzinfo=UTC)
    monkeypatch.setattr(trigger_timetable, "utcnow", lambda: fixed_now)
    timetable = coerce_to_core_timetable(_DAG.timetable)
    restriction = TimeRestriction(earliest=_DAG.start_date, latest=_DAG.end_date, catchup=_DAG.catchup)
    info = timetable.next_dagrun_info(last_automated_data_interval=None, restriction=restriction)
    assert info is not None
    run_after = info.run_after
    assert run_after == datetime(2026, 10, 3, 20, 0, tzinfo=UTC)
    # Airflow 3's default cron timetable sets the data interval to the exact trigger instant, so
    # data_interval_end is the 20:00 UTC tick and its UTC date is the exclusive end.
    interval_end = info.data_interval.end
    assert interval_end == run_after

    result, spies, _ = _run_task(
        params={},
        run_type="scheduled",
        run_id="scheduled__2026-10-03T20:00:00+00:00",
        data_interval_end=interval_end,
    )

    assert result == {"dry_run": False}
    windows = spies["load"].call_args.args[4]
    assert set(windows) == set(FEEDS)
    assert windows["cost_report"] == (date(2026, 9, 3), date(2026, 10, 3))
    assert windows["usage_report"] == (date(2026, 9, 3), date(2026, 10, 3))
    assert windows["user_cost_report"] == (date(2026, 9, 3), date(2026, 10, 3))
    assert windows["users"] == (date(2026, 9, 30), date(2026, 10, 3))
    assert windows["summaries"] == (date(2026, 9, 30), date(2026, 10, 3))


def test_a_scheduled_run_without_data_interval_end_fails_before_fetching():
    load = MagicMock()
    with pytest.raises(ValueError, match="data_interval_end"):
        _run_task(params={}, run_type="scheduled", load=load)
    load.assert_not_called()


def test_a_manual_run_uses_explicit_closed_bounds_and_the_attempt_id():
    result, spies, connection = _run_task(
        params={"start_date": "2026-10-01", "end_date": "2026-10-03", "dry_run": False},
        run_id="manual__2026-10-18T00:00:00+00:00",
        try_number=2,
        data_interval_end=datetime(2026, 10, 5, 20, tzinfo=UTC),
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


def test_a_manual_run_including_dry_run_rejects_missing_or_open_bounds_before_fetching():
    for params in (
        {},
        {"dry_run": True},
        {"start_date": "", "end_date": "2026-10-03"},
        {"start_date": "2026-10-03", "end_date": "2026-10-01"},
        {"start_date": "2026-10-01", "end_date": "2999-01-01"},
    ):
        with pytest.raises(ValueError):
            _run_task(params=params)


def test_a_dry_run_opens_no_connection_and_writes_nothing():
    payload = {"dry_run": True, "coverage": {}}
    result, spies, _ = _run_task(
        params={"start_date": "2026-10-01", "end_date": "2026-10-03", "dry_run": True},
        data_interval_end=datetime(2026, 10, 3, 20, tzinfo=UTC),
        load=MagicMock(return_value=payload),
    )

    assert result == payload
    spies["connect"].assert_not_called()
    assert spies["load"].call_args.kwargs["dry_run"] is True
    manual_windows = spies["load"].call_args.args[4]
    assert manual_windows["cost_report"] == (date(2026, 10, 1), date(2026, 10, 3))
    assert all(window == manual_windows["cost_report"] for window in manual_windows.values())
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
