"""Structure and wiring of the HubSpot companion activity-association loader DAG."""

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


_DAG_FILE = str(Path(__file__).resolve().parents[2] / "dags" / "extract_hubspot_companion.py")
with suppress_logging("airflow"):
    _DAG = DagBag(dag_folder=_DAG_FILE).dags.get("extract_hubspot_companion")

VARIABLES = {
    "hubspot_companion_loader_token": "pat-test-token",
    "hubspot_companion_landing_schema": "dev.hubspot",
    "hubspot_companion_activity_source": "raw.hubspot",
    "hubspot_companion_databricks_conn_id": "databricks_hubspot_loader",
}


def _globals(task_id="extract_calls"):
    """The task callable's own globals, the dict it resolves names from.

    The DagBag imports the DAG file itself, so patching a module the test imported would
    hit a different instance.
    """
    operator = _DAG.get_task(task_id)
    callable_ = getattr(operator, "python_callable", None)
    assert callable_ is not None, f"{task_id} has no python callable"
    return callable_.__globals__


def test_dag_loads():
    assert _DAG is not None, f"extract_hubspot_companion failed to load from {_DAG_FILE}"


def test_the_dag_deploys_paused_and_runs_one_at_a_time():
    assert _DAG.is_paused_upon_creation is True
    assert _DAG.max_active_runs == 1
    assert _DAG.catchup is False


def test_one_task_per_activity_type_plus_the_contacts_read():
    """The four activity types, and the contacts task, which is deliberately the only
    non-activity task in this DAG: it reads every live contact each run, so it needs no sweep DAG
    of its own, and it is independent of the four."""
    assert {task.task_id for task in _DAG.tasks} == {
        "extract_calls",
        "extract_meetings",
        "extract_notes",
        "extract_tasks",
        "extract_contact_company_links",
    }


def test_the_contacts_task_is_independent_of_the_four_activity_tasks():
    """A slow or failed contacts run must not delay the activity tasks that feed the 12:02 and
    00:02 builds, so nothing may depend on it and it may depend on nothing."""
    contacts = _DAG.get_task("extract_contact_company_links")

    assert contacts.upstream_list == []
    assert contacts.downstream_list == []
    for task in _DAG.tasks:
        if task.task_id != "extract_contact_company_links":
            assert contacts not in task.upstream_list


def test_every_task_has_its_own_concurrency_slot():
    """A cap equal to the task count means no task ever queues another.

    Four slots for five tasks would let a 30-minute first contacts load hold the slot an activity
    task is waiting for, which is the delay the contacts task must not cause.
    """
    assert _DAG.max_active_tasks == len(_DAG.tasks)


def test_the_contacts_task_timeout_covers_a_first_load_and_bounds_a_stuck_one():
    """The first load is about 25 to 30 minutes for 333,000 contacts and every later run is 10
    to 12, so the timeout is that with a wide margin rather than a tight fit."""
    contacts = _DAG.get_task("extract_contact_company_links")
    timeout = contacts.execution_timeout

    assert timeout is not None
    assert timeout.total_seconds() >= 60 * 30
    # The activity tasks keep their default, so this budget is the only one widened.
    for task in _DAG.tasks:
        if task.task_id != "extract_contact_company_links":
            assert task.execution_timeout is None


def test_the_dag_has_no_run_timeout_that_would_kill_a_healthy_first_load():
    """What has to finish before 12:02 is each task's success, not the DAG run, so a run-level
    timeout would kill a healthy first contacts load to protect a deadline nothing waits on.
    `max_active_runs=1` already keeps a second run from overlapping."""
    assert _DAG.dagrun_timeout is None
    assert _DAG.max_active_runs == 1


def test_the_tasks_are_independent_so_one_slow_type_cannot_hold_the_rest():
    for task in _DAG.tasks:
        assert task.upstream_list == []


def test_the_names_are_variables_so_the_cutover_is_configuration():
    """Every location and the connection come from Variables, so production can point them at
    `raw.hubspot` without a code change."""
    params = {name: param.value for name, param in _DAG.params.items()}
    assert params == {"activities": [], "full_sweep": False, "contacts": True}
    globals_ = _globals()
    assert globals_["LANDING_SCHEMA_VARIABLE"] == "hubspot_companion_landing_schema"
    assert globals_["ACTIVITY_SOURCE_VARIABLE"] == "hubspot_companion_activity_source"
    assert globals_["TOKEN_VARIABLE"] == "hubspot_companion_loader_token"
    assert globals_["CONNECTION_VARIABLE"] == "hubspot_companion_databricks_conn_id"


def test_the_task_names_derive_from_the_library_registry():
    """One list of activity types, so a fifth cannot be added to only one side."""
    assert _globals()["_ACTIVITY_NAMES"] == tuple(name for name, _ in _globals()["ACTIVITY_OBJECTS"])


@pytest.mark.parametrize(
    ("requested", "activity_object", "expected"),
    [
        ([], "calls", True),
        (["calls"], "calls", True),
        (["calls"], "notes", False),
        (["meetings", "notes"], "notes", True),
    ],
)
def test_the_activities_param_narrows_a_run(requested, activity_object, expected):
    should_extract = _globals()["should_extract"]
    assert should_extract(activity_object, requested) is expected


def test_an_unknown_activity_name_raises_rather_than_reading_nothing():
    """A typo in a manual trigger would otherwise be a green run that read nothing."""
    with pytest.raises(ValueError, match="Unknown activities"):
        _globals()["should_extract"]("calls", ["call"])


def test_a_landing_schema_variable_splits_into_catalog_and_schema():
    assert _globals()["split_qualified_name"]("dev.hubspot", "x") == ("dev", "hubspot")


@pytest.mark.parametrize("value", ["", "hubspot", "a.b.c", "a."])
def test_a_malformed_landing_schema_variable_names_itself(value):
    with pytest.raises(ValueError, match="x must be"):
        _globals()["split_qualified_name"](value, "x")


class FakeConnection:
    closed = False

    def close(self):
        self.closed = True


def _run_extract(task_id="extract_calls", params=None, variables=None):
    """Run one task's callable with the Variables and the Databricks connection stubbed."""
    variables = VARIABLES if variables is None else variables
    captured = {}

    def get(name, default=None):
        if name in variables:
            return variables[name]
        if default is not None:
            return default
        raise KeyError(name)

    def fake_extract(connection, config, activity_object, activity_type, session=None):
        captured.update(
            config=config,
            activity_object=activity_object,
            activity_type=activity_type,
        )
        return {"activity_type": activity_type}

    connection = FakeConnection()
    globals_ = _globals(task_id)
    context = {
        "params": params or {"activities": [], "full_sweep": False},
        "dag_run": type("Run", (), {"run_id": "scheduled__run"})(),
    }
    with patch.dict(
        globals_,
        {
            "Variable": MagicMock(get=Mock(side_effect=get)),
            "connect_from_conn_id": Mock(return_value=connection),
            "extract_activity_associations": MagicMock(side_effect=fake_extract),
            "get_current_context": Mock(return_value=context),
        },
    ):
        result = _DAG.get_task(task_id).python_callable()
    return result, captured, connection


def test_a_task_builds_its_config_from_the_variables_at_run_time():
    result, captured, connection = _run_extract()

    assert result == {"activity_type": "CALL"}
    assert captured["activity_object"] == "calls"
    assert captured["activity_type"] == "CALL"
    config = captured["config"]
    assert config.catalog == "dev"
    assert config.schema == "hubspot"
    assert config.source_prefix == "raw.hubspot"
    assert config.api_token == "pat-test-token"
    assert config.dag_run_id == "scheduled__run"
    assert config.full_sweep is False
    assert connection.closed is True


def test_the_loader_connection_has_no_fallback_to_the_shared_one():
    """The DAG names a Variable, never a default.

    An unset Variable raises inside `connect_from_conn_id` rather than borrowing the shared
    `databricks_conn_id`, which resolves to the `airflow` service principal: that runs every
    other DAG and must not hold a raw writer role. This asserts the call site; the raise
    itself is covered in test_databricks_utils.
    """
    source = Path(_DAG_FILE).read_text()
    assert "connect_from_conn_id(CONNECTION_VARIABLE)" in source
    assert "connect_from_conn_id()" not in source


def test_the_loader_connection_variable_is_passed_to_the_connector():
    globals_ = _globals()
    connect = Mock(return_value=FakeConnection())
    context = {
        "params": {"activities": [], "full_sweep": False},
        "dag_run": type("Run", (), {"run_id": "scheduled__run"})(),
    }
    with patch.dict(
        globals_,
        {
            "Variable": MagicMock(get=Mock(side_effect=lambda n, default=None: VARIABLES[n])),
            "connect_from_conn_id": connect,
            "extract_activity_associations": Mock(return_value={"activity_type": "CALL"}),
            "get_current_context": Mock(return_value=context),
        },
    ):
        _DAG.get_task("extract_calls").python_callable()
    connect.assert_called_once_with("hubspot_companion_databricks_conn_id")


def test_the_cadence_is_in_the_code_not_the_environment():
    """11:30 and 23:30, after the pipeline and before the 12:02 and 00:02 builds."""
    assert _DAG.timetable.expression == "30 11,23 * * *"
    assert _DAG.is_paused_upon_creation is True


def test_a_skipped_activity_opens_no_connection():
    result, captured, _ = _run_extract(
        task_id="extract_notes", params={"activities": ["calls"], "full_sweep": False}
    )

    assert result["skipped"] is True
    assert captured == {}


def test_the_token_is_stripped_so_a_pasted_newline_cannot_reach_the_header():
    _, captured, _ = _run_extract(
        variables={**VARIABLES, "hubspot_companion_loader_token": "  pat-test-token\n"}
    )

    assert captured["config"].api_token == "pat-test-token"


def test_a_full_sweep_param_reaches_the_config():
    _, captured, _ = _run_extract(params={"activities": [], "full_sweep": True})

    assert captured["config"].full_sweep is True


# --- the contacts task -------------------------------------------------------


def _run_contacts(params=None, variables=None, try_number=1):
    """Run the contacts task's callable with Variables, the connection and the read stubbed."""
    variables = VARIABLES if variables is None else variables
    captured = {}

    def get(name, default=None):
        if name in variables:
            return variables[name]
        if default is not None:
            return default
        raise KeyError(name)

    def fake_extract(connection, config, session=None):
        captured["config"] = config
        return {"contacts_read": 0}

    connection = FakeConnection()
    globals_ = _globals("extract_contact_company_links")
    context = {
        "params": params or {"activities": [], "full_sweep": False, "contacts": True},
        "dag_run": type("Run", (), {"run_id": "scheduled__run"})(),
        "ti": type("Ti", (), {"try_number": try_number})(),
    }
    with patch.dict(
        globals_,
        {
            "Variable": MagicMock(get=Mock(side_effect=get)),
            "connect_from_conn_id": Mock(return_value=connection),
            "extract_contact_company_links": MagicMock(side_effect=fake_extract),
            "get_current_context": Mock(return_value=context),
        },
    ):
        result = _DAG.get_task("extract_contact_company_links").python_callable()
    return result, captured, connection


def test_the_contacts_task_builds_its_config_from_the_variables_at_run_time():
    _, captured, connection = _run_contacts()

    config = captured["config"]
    assert config.catalog == "dev"
    assert config.schema == "hubspot"
    # The contacts worklist is Lakeflow's contacts table in the same schema the activity worklist
    # reads, so one Variable points at both.
    assert config.source_prefix == "raw.hubspot"
    assert config.api_token == "pat-test-token"
    assert connection.closed is True


def test_the_contacts_task_is_attempt_scoped_so_a_retry_cannot_publish_a_failed_attempt():
    """A retry runs under the same dag run id, so the attempt id is the run plus the try number.

    Landing under the bare run id would let a retry write the marker that publishes the failed
    attempt's rows, including contacts the retry has not reached yet.
    """
    _, first, _ = _run_contacts(try_number=1)
    _, retried, _ = _run_contacts(try_number=2)

    assert first["config"].run_id == "scheduled__run.1"
    assert retried["config"].run_id == "scheduled__run.2"
    assert first["config"].run_id != retried["config"].run_id


def test_the_contacts_param_skips_the_contacts_task_and_no_connection():
    result, captured, connection = _run_contacts(
        params={"activities": [], "full_sweep": False, "contacts": False}
    )

    assert result["skipped"] is True
    assert captured == {}
    assert connection.closed is False


def test_the_activities_param_does_not_touch_the_contacts_task():
    """Narrowing a manual run to one activity type must not silently skip the contacts read."""
    result, captured, _ = _run_contacts(
        params={"activities": ["calls"], "full_sweep": False, "contacts": True}
    )

    assert "skipped" not in result
    assert "config" in captured


def test_the_contacts_token_is_stripped_so_a_pasted_newline_cannot_reach_the_header():
    _, captured, _ = _run_contacts(
        variables={**VARIABLES, "hubspot_companion_loader_token": "  pat-test-token\n"}
    )

    assert captured["config"].api_token == "pat-test-token"


def test_the_contacts_task_reads_its_source_from_a_variable_named_for_the_companion_schema():
    """The module's own source Variable name is pinned in its own tests; this pins that the DAG
    passes the one Variable rather than a second, so the two worklists cannot be pointed apart."""
    globals_ = _globals("extract_contact_company_links")

    assert globals_["ACTIVITY_SOURCE_VARIABLE"] == "hubspot_companion_activity_source"
