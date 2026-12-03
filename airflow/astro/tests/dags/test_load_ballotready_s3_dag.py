"""Behavioural assertions for the BallotReady S3 loader DAG.

Loaded from the file path rather than the configured dags_folder, matching
test_load_bifrost_usage_dag.py, so CI needs no metastore. These call the task callables rather than
reading the DAG file as text: a source-grep test passes just as happily against a DAG that does
nothing.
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


_DAG_FILE = str(Path(__file__).resolve().parents[2] / "dags" / "load_ballotready_s3.py")

with suppress_logging("airflow"):
    _DAG = DagBag(dag_folder=_DAG_FILE).dags.get("load_ballotready_s3")

_STREAM_TASK_IDS = ["candidacies_v3", "office_holders_v3", "recruitment_v1"]


def _callable(task_id):
    """Patching the callable's own `__globals__` targets the dict the function resolves names from,
    which is correct however the DagBag loaded the module."""
    operator = _DAG.get_task(task_id)
    callable_ = getattr(operator, "python_callable", None)
    assert callable_ is not None, f"{task_id} has no python callable"
    return callable_


def _run(task_id, params=None, land=None, spies=None):
    """Call a stream task with its Airflow surface patched to a fake warehouse.

    `spies`, if given, is filled with the mocks so a test can assert on the connection and the
    connector whether the callable returned or raised.
    """
    connection = MagicMock()
    connect = MagicMock(return_value=connection)
    land = land or MagicMock(return_value=7)
    if spies is not None:
        spies.update(connection=connection, connect=connect, land=land)

    callable_ = _callable(task_id)
    with (
        patch.dict(callable_.__globals__, {"connect_from_conn_id": connect, "land_stream": land}),
        patch.dict(
            callable_.__globals__,
            {
                "Variable": MagicMock(get=Mock(return_value="raw.ballotready")),
                "get_current_context": Mock(return_value={"params": params or {}}),
            },
        ),
    ):
        return callable_()


def test_dag_loads_paused_serialised_and_weekly():
    """Paused because the SP's secret and the connection do not exist yet. One active run, because
    two would race COPY INTO's bookkeeping. Monday only, because the export is weekly."""
    assert _DAG is not None
    assert _DAG.is_paused_upon_creation is True
    assert _DAG.max_active_runs == 1
    assert _DAG.catchup is False
    assert _DAG.timetable.expression == "0 10 * * 1"
    assert sorted(task.task_id for task in _DAG.tasks) == sorted(_STREAM_TASK_IDS)


def test_no_fallback_to_the_shared_connection():
    """A missing loader Variable must fail rather than resolve to the shared `databricks_conn_id`,
    which runs as the `airflow` principal and must not hold a raw writer role."""
    spies = {}
    _run("candidacies_v3", spies=spies)
    spies["connect"].assert_called_once_with("ballotready_s3_databricks_conn_id")

    source = Path(_DAG_FILE).read_text()
    assert '"databricks_conn_id"' not in source


def test_an_unknown_stream_in_the_param_fails_the_run():
    """A typo must not look like a green run that landed nothing."""
    with pytest.raises(ValueError, match="Unknown streams"):
        _run("candidacies_v3", params={"streams": ["candidacies"]})


def test_a_run_lands_its_stream_and_closes_the_connection():
    spies = {}
    result = _run("office_holders_v3", spies=spies)
    assert result == {"stream": "office_holders_v3", "rows_landed": 7}
    assert spies["land"].call_args.args[3].name == "office_holders_v3"
    spies["connection"].close.assert_called_once()


def test_the_connection_closes_even_when_the_load_raises():
    """A leaked connection holds a warehouse session open, so the close is in a `finally`."""
    spies = {}
    with pytest.raises(RuntimeError):
        _run("recruitment_v1", land=MagicMock(side_effect=RuntimeError("gone")), spies=spies)
    spies["connection"].close.assert_called_once()


def test_dry_run_opens_no_connection():
    """A dry run exists to show what would run."""
    spies = {}
    result = _run("candidacies_v3", params={"dry_run": True}, spies=spies)
    spies["connect"].assert_not_called()
    assert spies["land"].call_args.kwargs["dry_run"] is True
    assert result["dry_run"] is True


def test_zero_landed_is_logged_not_failed():
    """COPY INTO skips files it already loaded, so failing on zero would make every re-run red."""
    result = _run("recruitment_v1", land=MagicMock(return_value=0))
    assert result == {"stream": "recruitment_v1", "rows_landed": 0}
