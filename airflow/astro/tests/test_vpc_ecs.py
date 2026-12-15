"""Tests for VpcEcsTaskOperator and per-run task definition registration."""

import json
from unittest.mock import MagicMock

import pytest
from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator
from include.operators import vpc_ecs
from include.operators.vpc_ecs import VpcEcsConfig, VpcEcsTaskOperator, load_config

CONFIG = {
    "cluster": "data-platform-jobs-dev",
    "launcher_function": "data-platform-jobs-launcher-dev",
    "log_group": "/ecs/data-platform-jobs-dev",
    "region": "us-west-2",
}
SHA = "0123456789abcdef" * 4


@pytest.fixture
def config(monkeypatch):
    raw = {"value": json.dumps(CONFIG)}
    monkeypatch.setattr(vpc_ecs, "_read_config_variable", lambda: raw["value"])
    return raw


def _operator(**kwargs) -> VpcEcsTaskOperator:
    kwargs.setdefault("image_tag", SHA)
    return VpcEcsTaskOperator(
        task_id="step",
        command=["load-staging", "--table", "district"],
        environment={"AIRFLOW_VAR_DATABRICKS_CATALOG": "cat"},
        **kwargs,
    )


def _executed(monkeypatch, op) -> EcsRunTaskOperator:
    """Run execute() with the provider's own execute stubbed; return the state it saw."""
    seen = {}

    def fake_execute(self, context):
        seen["op"] = self
        return "ok"

    monkeypatch.setattr(EcsRunTaskOperator, "execute", fake_execute)
    op.execute({})
    return seen["op"]


def test_operator_sets_no_network_placement(config, monkeypatch):
    """Placement is the launcher function's; nothing here can choose it."""
    op = _executed(monkeypatch, _operator())
    assert op.network_configuration is None
    assert op.cluster == "data-platform-jobs-dev"


def test_operator_is_deferrable_and_pushes_the_last_log_line():
    op = _operator()
    assert op.deferrable is True
    assert op.do_xcom_push is True
    assert op.reattach is True
    assert op.stop_task_on_failure is True
    assert op.aws_conn_id == "aws_vpc_ecs"


def test_rendered_overrides_show_the_command():
    op = _operator()
    assert op.overrides == {
        "containerOverrides": [{"name": "job", "command": ["load-staging", "--table", "district"]}]
    }


def test_stream_prefix_matches_the_container_streams(config, monkeypatch):
    """Task definition prefix `job` + container `job` gives streams job/job/<task id>."""
    op = _executed(monkeypatch, _operator())
    assert op.awslogs_group == "/ecs/data-platform-jobs-dev"
    assert op.awslogs_region == "us-west-2"
    op.arn = "arn:aws:ecs:us-west-2:333022194791:task/data-platform-jobs-dev/abc123"
    assert op._get_logs_stream_name() == "job/job/abc123"


def test_resumed_task_reads_its_logs_from_the_same_stream(config, monkeypatch):
    """A deferred task resumes on a fresh instance: execute_complete must see the config too."""
    calls = _logs(monkeypatch, ["RESULT 1234"])
    monkeypatch.setattr(EcsRunTaskOperator, "_after_execution", lambda self: None)
    op = _operator()
    assert _finish(op) == "1234"
    assert calls[0]["logGroupName"] == "/ecs/data-platform-jobs-dev"
    assert op.region_name == "us-west-2"


def test_a_failed_task_raises_before_reading_logs(config, monkeypatch):
    calls = _logs(monkeypatch, ["RESULT 1234"])
    with pytest.raises(Exception, match="Error in task execution"):
        _operator().execute_complete({}, {"status": "error", "message": "boom"})
    assert calls == []


def test_config_is_not_read_at_parse_time(monkeypatch):
    def boom():
        raise AssertionError("Variable read at parse time")

    monkeypatch.setattr(vpc_ecs, "_read_config_variable", boom)
    _operator()


def test_missing_config_key_is_named(config):
    config["value"] = json.dumps({k: v for k, v in CONFIG.items() if k != "launcher_function"})
    with pytest.raises(ValueError, match="launcher_function"):
        load_config()


def test_config_round_trip(config):
    assert load_config() == VpcEcsConfig(**CONFIG)


# --- starting through the launcher -----------------------------------------


@pytest.fixture
def launcher(config, monkeypatch):
    calls = []

    def invoke(self, payload):
        calls.append((self.aws_conn_id, payload))
        return {"task_arn": "arn:aws:ecs:us-west-2:333022194791:task/data-platform-jobs-dev/abc123"}

    monkeypatch.setattr(VpcEcsTaskOperator, "_invoke_launcher", invoke)
    return calls


def _started(op) -> dict:
    op._apply_config()
    op._started_by = "4f9e3c1a-0000-4000-8000-000000000001"
    op._start_task()
    return op


def test_start_goes_through_the_launcher_with_only_what_a_step_varies(launcher):
    op = _started(_operator())
    [(conn, payload)] = launcher
    assert conn == "aws_vpc_ecs"
    assert payload == {
        "image_tag": SHA,
        "started_by": "4f9e3c1a-0000-4000-8000-000000000001",
        "command": ["load-staging", "--table", "district"],
        "environment": {"AIRFLOW_VAR_DATABRICKS_CATALOG": "cat"},
    }
    assert op.arn == "arn:aws:ecs:us-west-2:333022194791:task/data-platform-jobs-dev/abc123"
    assert op._get_logs_stream_name() == "job/job/abc123"


def test_start_never_calls_run_task_directly(launcher, monkeypatch):
    client = MagicMock()
    monkeypatch.setattr(VpcEcsTaskOperator, "client", client)
    _started(_operator())
    client.run_task.assert_not_called()
    client.register_task_definition.assert_not_called()


def test_a_launcher_error_fails_the_step(config, monkeypatch):
    def invoke(self, payload):
        raise RuntimeError("launcher: RunTask failed: RESOURCE:MEMORY")

    monkeypatch.setattr(VpcEcsTaskOperator, "_invoke_launcher", invoke)
    with pytest.raises(RuntimeError, match="RESOURCE:MEMORY"):
        _started(_operator())


@pytest.mark.parametrize(
    "tag", ["", "latest", SHA[:-1], SHA.upper(), "0123456789abcdef0123456789abcdef01234567"]
)
def test_a_malformed_image_tag_fails_before_launch(launcher, tag):
    with pytest.raises(ValueError, match="image tag"):
        _started(_operator(image_tag=tag))
    assert launcher == []


def test_image_tag_is_templated():
    assert "image_tag" in VpcEcsTaskOperator.template_fields


def test_default_image_is_the_digest_of_the_include_tree():
    from include.vpc_jobs.image_tag import image_tag

    op = VpcEcsTaskOperator(task_id="step", command=["swap"])
    assert op.image_tag == image_tag()


def test_the_launcher_gets_the_rendered_command_and_environment(launcher):
    """Counts reach a step through templates; the launcher must receive the
    rendered values, not the template text."""
    op = VpcEcsTaskOperator(
        task_id="step",
        image_tag="{{ params.tag }}",
        command=["quality-checks", "--count", "{{ params.count }}"],
        environment={"AIRFLOW_VAR_DATABRICKS_CATALOG": "{{ params.catalog }}"},
        params={"tag": SHA, "count": "1200", "catalog": "cat"},
    )
    from jinja2 import Environment

    op.render_template_fields({"params": op.params}, jinja_env=Environment())
    _started(op)
    [(_, payload)] = launcher
    assert payload["command"] == ["quality-checks", "--count", "1200"]
    assert payload["environment"] == {"AIRFLOW_VAR_DATABRICKS_CATALOG": "cat"}
    assert payload["image_tag"] == SHA


# --- the step's result, read from the log ---------------------------------


@pytest.fixture(autouse=True)
def no_wait(monkeypatch):
    """The result read waits between re-reads; tests don't."""
    sleeps = []
    monkeypatch.setattr(vpc_ecs.time, "sleep", sleeps.append)
    return sleeps


def _logs(monkeypatch, messages):
    """Stub CloudWatch: the stream holds `messages`, oldest first."""
    client = MagicMock()
    calls = []

    def get_log_events(**kwargs):
        calls.append(kwargs)
        events = [{"message": m} for m in messages]
        return {"events": events[-kwargs.get("limit", 10000) :]}

    client.get_log_events.side_effect = get_log_events
    monkeypatch.setattr(vpc_ecs, "_logs_client", lambda op: client)
    return calls


def _completed(monkeypatch, config) -> VpcEcsTaskOperator:
    op = _operator()
    monkeypatch.setattr(EcsRunTaskOperator, "_after_execution", lambda self: None)
    return op


def _finish(op):
    return op.execute_complete(
        {},
        {
            "status": "success",
            "task_arn": "arn:aws:ecs:us-west-2:333022194791:task/data-platform-jobs-dev/abc123",
            "cluster": "data-platform-jobs-dev",
        },
    )


def test_the_result_is_the_last_marked_line_even_if_a_library_logs_after_it(config, monkeypatch):
    """The Databricks connector logs during interpreter shutdown, after the step
    printed its count; that line must not become the result."""
    calls = _logs(
        monkeypatch,
        [
            "2026-12-11 04:23:23,477 INFO airflow.task: Loaded 132509 rows into staging.District_new",
            "RESULT 132509",
            "2026-12-11 04:23:23,495 INFO databricks.sql.auth.retry: Received status code 200 for POST request",
        ],
    )
    assert _finish(_completed(monkeypatch, config)) == "132509"
    assert calls[0]["logStreamName"] == "job/job/abc123"
    assert calls[0]["logGroupName"] == "/ecs/data-platform-jobs-dev"


def test_a_step_that_printed_no_result_fails_rather_than_passing_a_log_line_on(config, monkeypatch):
    _logs(monkeypatch, ["2026-12-11 INFO something", "2026-12-11 INFO something else"])
    with pytest.raises(RuntimeError, match="RESULT"):
        _finish(_completed(monkeypatch, config))


def test_an_unmarked_number_is_not_mistaken_for_the_result(config, monkeypatch):
    _logs(monkeypatch, ["RESULT 12", "99"])
    assert _finish(_completed(monkeypatch, config)) == "12"


def _paged_logs(monkeypatch, pages):
    """Stub CloudWatch's backward paging: `pages` is newest first, each a list of
    messages; an empty page with a token is what GetLogEvents can return while
    older events still exist. The token stops changing at the start of the stream."""
    client = MagicMock()
    calls = []

    def get_log_events(**kwargs):
        calls.append(kwargs)
        i = int(kwargs.get("nextToken", "b0")[1:])
        page = pages[i] if i < len(pages) else []
        nxt = f"b{min(i + 1, len(pages))}"
        return {"events": [{"message": m} for m in page], "nextBackwardToken": nxt}

    client.get_log_events.side_effect = get_log_events
    monkeypatch.setattr(vpc_ecs, "_logs_client", lambda op: client)
    return calls


def test_an_empty_first_page_does_not_hide_the_result(config, monkeypatch):
    """GetLogEvents may answer with no events and a token while the stream holds
    them: three prod tasks failed on their first try that way, with the RESULT
    line already in CloudWatch. The read follows the token back."""
    calls = _paged_logs(monkeypatch, [[], ["RESULT ok"]])
    assert _finish(_completed(monkeypatch, config)) == "ok"
    assert calls[1]["nextToken"] == "b1"
    assert calls[1]["startFromHead"] is False


def test_paging_stops_at_the_start_of_the_stream(config, monkeypatch, no_wait):
    """No RESULT anywhere: each read pages back to the stream's start (token
    unchanged) and stops, and the whole read gives up after its re-reads."""
    calls = _paged_logs(monkeypatch, [[], ["INFO only"]])
    with pytest.raises(RuntimeError, match="RESULT"):
        _finish(_completed(monkeypatch, config))
    reads = vpc_ecs._RESULT_READ_ATTEMPTS
    assert len(calls) == reads * 3  # empty page, the INFO page, the unchanged token
    assert no_wait == [vpc_ecs._RESULT_READ_WAIT_SECONDS] * (reads - 1)


def test_a_result_that_lands_late_is_found_on_a_re_read(config, monkeypatch):
    """CloudWatch can lag the container's exit: the first read sees the stream
    without its last line, a later read sees it."""
    client = MagicMock()
    reads = iter([["INFO done"], ["INFO done", "RESULT 20"]])
    client.get_log_events.side_effect = lambda **kw: {
        "events": [{"message": m} for m in next(reads)],
    }  # no token: each read is one page, so only a re-read can see the line
    monkeypatch.setattr(vpc_ecs, "_logs_client", lambda op: client)
    assert _finish(_completed(monkeypatch, config)) == "20"
    assert client.get_log_events.call_count == 2


def test_the_read_looks_only_as_far_back_as_the_tail(config, monkeypatch):
    """A RESULT line older than the last 200 lines is not the step's result."""
    _paged_logs(monkeypatch, [["x"] * 150, ["y"] * 150, ["RESULT old"]])
    with pytest.raises(RuntimeError, match="RESULT"):
        _finish(_completed(monkeypatch, config))
