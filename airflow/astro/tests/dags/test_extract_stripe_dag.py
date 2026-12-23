"""Behavioural assertions for the extract_stripe DAG.

Loaded from the file path rather than the configured dags_folder, matching the other loader DAG
tests. These call the task callables rather than reading the DAG file as text.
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


_DAG_FILE = str(Path(__file__).resolve().parents[2] / "dags" / "extract_stripe.py")
with suppress_logging("airflow"):
    _DAG = DagBag(dag_folder=_DAG_FILE).dags.get("extract_stripe")

_STREAM_TASK_IDS = [
    "accounts",
    "application_fees",
    "application_fees_refunds",
    "balance_transactions",
    "charges",
    "checkout_sessions",
    "customer_balance_transactions",
    "customers",
    "invoice_items",
    "invoice_line_items",
    "invoices",
    "payouts",
    "plans",
    "prices",
    "products",
    "promotion_codes",
    "refunds",
    "subscription_items",
    "subscription_schedule",
    "subscriptions",
    "transfer_reversals",
    "transfers",
]


def _callable(task_id):
    operator = _DAG.get_task(task_id)
    callable_ = getattr(operator, "python_callable", None)
    assert callable_ is not None, f"{task_id} has no python callable"
    return callable_


def _variables(**overrides):
    values = {
        "stripe_api_key": "rk_test_tok",
        "stripe_landing_schema": "raw.stripe",
        "stripe_databricks_conn_id": "databricks_stripe_loader",
    }
    values.update(overrides)
    return MagicMock(get=Mock(side_effect=lambda name, **kw: values[name]))


def _context(params=None, run_id="scheduled__1", try_number=1):
    return Mock(
        return_value={
            "params": params or {},
            "dag_run": Mock(run_id=run_id),
            "ti": Mock(try_number=try_number),
        }
    )


def test_dag_loads():
    assert _DAG is not None, f"extract_stripe failed to load from {_DAG_FILE}"


def test_it_deploys_paused_daily_and_serialised():
    assert _DAG.is_paused_upon_creation is True
    assert _DAG.max_active_runs == 1
    assert _DAG.catchup is False
    assert _DAG.timetable.expression == "0 22 * * *"
    assert sorted(task.task_id for task in _DAG.tasks) == sorted(_STREAM_TASK_IDS)


def test_every_stream_gets_its_own_task_with_retries():
    for task_id in _STREAM_TASK_IDS:
        task = _DAG.get_task(task_id)
        assert task.retries == 3, task_id


def test_no_fallback_to_the_shared_connection():
    """A missing loader Variable must fail rather than resolve to the shared `databricks_conn_id`."""
    calls = {}

    def fake_extract(connection, session, config, stream):
        calls.update({"connection": connection, "config": config, "stream": stream})
        return {"stream": stream, "records": 0, "rows_landed": 0, "dry_run": False}

    connection = MagicMock()
    session = MagicMock()
    extract = _callable("charges")
    connect = MagicMock(return_value=connection)
    with patch.dict(
        extract.__globals__,
        {
            "connect_from_conn_id": connect,
            "make_session": MagicMock(return_value=session),
            "extract_stream": fake_extract,
            "Variable": _variables(),
            "get_current_context": _context(run_id="scheduled__1", try_number=2),
        },
    ):
        result = extract()

    assert result == {"stream": "charges", "records": 0, "rows_landed": 0, "dry_run": False}
    connect.assert_called_once_with("stripe_databricks_conn_id")
    assert calls["stream"] == "charges"
    assert (calls["config"].catalog, calls["config"].schema) == ("raw", "stripe")
    assert calls["config"].api_key == "rk_test_tok"
    assert calls["config"].run_id == "scheduled__1.2"
    connection.close.assert_called_once()
    session.close.assert_called_once()


def test_the_shared_databricks_variable_is_never_the_loader_connection():
    source = Path(_DAG_FILE).read_text()
    assert '"databricks_conn_id"' not in source
    assert "'databricks_conn_id'" not in source


def test_a_missing_loader_variable_raises_rather_than_connecting():
    extract = _callable("charges")
    with (
        patch.dict(
            extract.__globals__,
            {
                "connect_from_conn_id": MagicMock(),
                "make_session": MagicMock(),
                "Variable": MagicMock(get=Mock(side_effect=KeyError("missing"))),
                "get_current_context": _context(),
            },
        ),
        pytest.raises(KeyError),
    ):
        extract()


def test_an_unknown_stream_in_the_param_fails_the_run():
    with pytest.raises(ValueError, match="Unknown streams"):
        _run("charges", params={"streams": ["charge"]})


def test_the_streams_param_skips_a_task_that_was_not_requested():
    result = _run("payouts", params={"streams": ["charges"]})
    assert result == {"stream": "payouts", "skipped": True}


def test_a_dry_run_opens_no_connection_and_closes_the_session():
    connect = MagicMock()
    session = MagicMock()
    extract = _callable("charges")
    captured = {}

    def fake_extract(connection, session_, config, stream):
        captured["connection"] = connection
        captured["config"] = config
        return {"stream": stream, "records": 3, "dry_run": True}

    with patch.dict(
        extract.__globals__,
        {
            "connect_from_conn_id": connect,
            "make_session": MagicMock(return_value=session),
            "extract_stream": fake_extract,
            "Variable": _variables(),
            "get_current_context": _context(params={"dry_run": True}),
        },
    ):
        result = extract()

    connect.assert_not_called()
    assert captured["connection"] is None
    assert captured["config"].dry_run is True
    session.close.assert_called_once()
    assert result == {"stream": "charges", "records": 3, "dry_run": True}


def test_the_connection_and_session_close_even_when_the_load_raises():
    connection = MagicMock()
    session = MagicMock()
    extract = _callable("charges")
    with (
        patch.dict(
            extract.__globals__,
            {
                "connect_from_conn_id": MagicMock(return_value=connection),
                "make_session": MagicMock(return_value=session),
                "extract_stream": MagicMock(side_effect=RuntimeError("gone")),
                "Variable": _variables(),
                "get_current_context": _context(),
            },
        ),
        pytest.raises(RuntimeError, match="gone"),
    ):
        extract()

    connection.close.assert_called_once()
    session.close.assert_called_once()


def _run(task_id, params=None, **kwargs):
    connection = MagicMock()
    session = MagicMock()
    extract = _callable(task_id)
    with patch.dict(
        extract.__globals__,
        {
            "connect_from_conn_id": MagicMock(return_value=connection),
            "make_session": MagicMock(return_value=session),
            "extract_stream": MagicMock(
                return_value={"stream": task_id, "records": 0, "rows_landed": 0, "dry_run": False}
            ),
            "Variable": _variables(**kwargs),
            "get_current_context": _context(params=params),
        },
    ):
        return extract()
