"""Behavioural assertions for the BallotReady S3 loader DAG.

Loaded from the file path directly rather than the configured dags_folder, matching
test_load_bifrost_usage_dag.py: CI does not point dags_folder at astro/dags, and building the
DagBag at collection time keeps this on real Airflow with no metastore dependency.

These call the task callables rather than reading the DAG file as text. A source-grep test passes
just as happily against a DAG that does nothing.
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
    """A task's callable.

    The DagBag imports the DAG file itself, so patching a module imported by the test would hit a
    different instance. Patching `_callable(...).__globals__` targets the dict the function
    actually resolves names from, which is correct however the module was loaded.
    """
    operator = _DAG.get_task(task_id)
    callable_ = getattr(operator, "python_callable", None)
    assert callable_ is not None, f"{task_id} has no python callable"
    return callable_


def _run(task_id, params=None, variables=None):
    """Call a stream task with its Airflow surface patched to a fake warehouse."""
    connection = MagicMock()
    connection.close = MagicMock()
    connect = MagicMock(return_value=connection)
    land = MagicMock(return_value=7)

    callable_ = _callable(task_id)
    globals_ = callable_.__globals__
    values = variables or {
        "ballotready_s3_landing_schema": "raw.ballotready",
        "ballotready_s3_databricks_conn_id": "databricks_ballotready_loader",
    }

    with (
        patch.dict(
            globals_,
            {"connect_from_conn_id": connect, "land_stream": land},
        ),
        patch.dict(
            globals_,
            {
                "Variable": MagicMock(get=Mock(side_effect=lambda name, **kw: values[name])),
                "get_current_context": Mock(return_value={"params": params or {}}),
            },
        ),
    ):
        return callable_(), connection, connect, land


def test_dag_loads():
    assert _DAG is not None, f"load_ballotready_s3 failed to load from {_DAG_FILE}"


def test_serialised_and_paused_on_creation():
    """`max_active_runs=1` so two runs cannot race COPY INTO's own bookkeeping. Paused because the
    SP's OAuth secret and the Astro connection do not exist yet, and unpausing is the activation
    step rather than something the deploy does."""
    assert _DAG.max_active_runs == 1
    assert _DAG.is_paused_upon_creation is True
    assert _DAG.catchup is False


def test_scheduled_after_the_monday_delivery():
    """BallotReady has delivered all three files by 09:03 UTC on each of the last twelve Mondays, so
    10:00 UTC follows it with an hour of slack and sits before the 12:02 build.

    Pinned to Monday deliberately. A daily cron is the mistake this test exists to catch: it would
    run six times a week that can only find nothing new.
    """
    assert _DAG.timetable.expression == "0 10 * * 1"


def test_one_task_per_stream_and_no_aws_dependency():
    """Three streams, three tasks, so one stream's failure retries alone. Nothing here lists or
    reads S3: COPY INTO reads it server-side, which is what keeps Astro out of the bucket."""
    assert sorted(task.task_id for task in _DAG.tasks) == sorted(_STREAM_TASK_IDS)

    source = Path(_DAG_FILE).read_text()
    for forbidden in ("boto3", "head_object", "botocore", "list_objects", "hive_partition"):
        assert forbidden not in source, f"{forbidden} would need AWS access for Airflow"


def test_streams_run_independently():
    """No stream's task depends on another: the three exports share nothing, and a serialised
    chain would make one slow stream delay the others for no gain."""
    for task_id in _STREAM_TASK_IDS:
        assert _DAG.get_task(task_id).upstream_task_ids == set(), task_id


def test_the_connection_is_resolved_by_variable_and_requires_its_own():
    """`connect_from_conn_id` does its own Variable lookup. Passing it the shared
    `databricks_conn_id` would run as the `airflow` principal, which must not hold a raw writer
    role, so the loader names its own connection and has no fallback."""
    _, _, connect, _ = _run("candidacies_v3")
    connect.assert_called_once_with("ballotready_s3_databricks_conn_id")


def test_there_is_no_fallback_to_the_shared_connection():
    """A missing loader Variable must fail rather than resolve to the shared `databricks_conn_id`,
    which runs as the `airflow` principal and must not hold a raw writer role.

    The DAG hands `connect_from_conn_id` a connection *name*, and that function does the Variable
    lookup itself, so a fallback would live here as a second name. Asserting the shared name's
    absence is the checkable form of "no fallback": a behaviour test at this layer cannot reach the
    lookup at all.
    """
    source = Path(_DAG_FILE).read_text()
    assert "ballotready_s3_databricks_conn_id" in source
    assert '"databricks_conn_id"' not in source
    assert "'databricks_conn_id'" not in source


def test_a_run_lands_its_stream_and_closes_the_connection():
    result, connection, _, land = _run("office_holders_v3")
    assert result == {"stream": "office_holders_v3", "rows_landed": 7}
    land.assert_called_once()
    assert land.call_args.args[3].name == "office_holders_v3"
    connection.close.assert_called_once()


def test_the_connection_is_closed_even_when_the_load_raises():
    """A leaked connection holds a warehouse session open. The DAG closes it in a `finally`, so a
    failed COPY INTO must not skip the close."""
    connection = MagicMock()
    connect = MagicMock(return_value=connection)
    land = MagicMock(side_effect=RuntimeError("warehouse gone"))

    callable_ = _callable("recruitment_v1")
    globals_ = callable_.__globals__
    with (
        patch.dict(globals_, {"connect_from_conn_id": connect, "land_stream": land}),
        patch.dict(
            globals_,
            {
                "Variable": MagicMock(get=Mock(return_value="raw.ballotready")),
                "get_current_context": Mock(return_value={"params": {}}),
            },
        ),
        pytest.raises(RuntimeError),
    ):
        callable_()

    connection.close.assert_called_once()


def test_the_streams_param_limits_what_lands():
    """A manual trigger can land one stream, which is how a single failed stream is re-run without
    touching the other two."""
    _, _, connect, land = _run("candidacies_v3", params={"streams": ["office_holders_v3"]})
    connect.assert_not_called()
    land.assert_not_called()


def test_an_unknown_stream_in_the_param_fails_the_run():
    """A typo must not look like a green run that landed nothing."""
    with pytest.raises(ValueError, match="Unknown streams"):
        _run("candidacies_v3", params={"streams": ["candidacies"]})


def test_no_streams_param_lands_every_stream():
    for task_id in _STREAM_TASK_IDS:
        result, _, _, land = _run(task_id, params={"streams": []})
        assert result["rows_landed"] == 7
        land.assert_called_once()


def test_dry_run_builds_statements_and_opens_no_connection():
    """A dry run exists to show what would run, so it must not reach the warehouse."""
    callable_ = _callable("candidacies_v3")
    globals_ = callable_.__globals__
    connect = MagicMock()

    with (
        patch.dict(globals_, {"connect_from_conn_id": connect}),
        patch.dict(
            globals_,
            {
                "Variable": MagicMock(get=Mock(return_value="raw.ballotready")),
                "get_current_context": Mock(return_value={"params": {"dry_run": True}}),
            },
        ),
    ):
        result = callable_()

    connect.assert_not_called()
    assert result["rows_landed"] == 0
    assert result["dry_run"] is True


def test_zero_landed_is_logged_as_expected_rather_than_failing():
    """COPY INTO skips files it has already loaded, so zero is the steady state. Failing on it
    would make every re-run red."""
    land = MagicMock(return_value=0)
    callable_ = _callable("recruitment_v1")
    globals_ = callable_.__globals__
    connection = MagicMock()

    with (
        patch.dict(
            globals_,
            {"connect_from_conn_id": MagicMock(return_value=connection), "land_stream": land},
        ),
        patch.dict(
            globals_,
            {
                "Variable": MagicMock(get=Mock(return_value="raw.ballotready")),
                "get_current_context": Mock(return_value={"params": {}}),
            },
        ),
    ):
        result = callable_()

    assert result == {"stream": "recruitment_v1", "rows_landed": 0}
