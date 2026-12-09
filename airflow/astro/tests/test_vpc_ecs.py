"""Tests for VpcEcsTaskOperator and per-run task definition registration."""

import json
from unittest.mock import MagicMock

import pytest
from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator
from include.operators import vpc_ecs
from include.operators.vpc_ecs import VpcEcsConfig, VpcEcsTaskOperator, load_config, register_task_definition

CONFIG = {
    "cluster": "data-platform-jobs-dev",
    "subnets": ["subnet-053357b931f0524d4", "subnet-0bb591861f72dcb7f"],
    "security_group": "sg-0123456789abcdef0",
    "task_definition_family": "data-platform-jobs-dev",
    "log_group": "/ecs/data-platform-jobs-dev",
    "region": "us-west-2",
    "image_repository": "333022194791.dkr.ecr.us-west-2.amazonaws.com/data-platform-jobs",
    "execution_role_arn": "arn:aws:iam::333022194791:role/data-platform-jobs-execution-dev",
}
SHA = "0123456789abcdef0123456789abcdef01234567"
TD_ARN = "arn:aws:ecs:us-west-2:333022194791:task-definition/data-platform-jobs-dev:7"


@pytest.fixture
def config(monkeypatch):
    raw = {"value": json.dumps(CONFIG)}
    monkeypatch.setattr(vpc_ecs, "_read_config_variable", lambda: raw["value"])
    return raw


def _operator(**kwargs) -> VpcEcsTaskOperator:
    return VpcEcsTaskOperator(
        task_id="step",
        task_definition=TD_ARN,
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


def test_operator_runs_in_private_subnets_without_a_public_ip(config, monkeypatch):
    op = _executed(monkeypatch, _operator())
    assert op.launch_type == "FARGATE"
    assert op.cluster == "data-platform-jobs-dev"
    assert op.network_configuration == {
        "awsvpcConfiguration": {
            "subnets": CONFIG["subnets"],
            "securityGroups": [CONFIG["security_group"]],
            "assignPublicIp": "DISABLED",
        }
    }


def test_operator_is_deferrable_and_pushes_the_last_log_line():
    op = _operator()
    assert op.deferrable is True
    assert op.do_xcom_push is True
    assert op.reattach is True
    assert op.stop_task_on_failure is True
    assert op.aws_conn_id == "aws_vpc_ecs"


def test_command_and_environment_reach_the_job_container():
    op = _operator()
    assert op.overrides == {
        "containerOverrides": [
            {
                "name": "job",
                "command": ["load-staging", "--table", "district"],
                "environment": [{"name": "AIRFLOW_VAR_DATABRICKS_CATALOG", "value": "cat"}],
            }
        ]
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
    seen = {}

    def fake_complete(self, context, event=None):
        seen.update(group=self.awslogs_group, region=self.region_name)
        return "1234"

    monkeypatch.setattr(EcsRunTaskOperator, "execute_complete", fake_complete)
    assert _operator().execute_complete({}, {"status": "success"}) == "1234"
    assert seen == {"group": "/ecs/data-platform-jobs-dev", "region": "us-west-2"}


def test_config_is_not_read_at_parse_time(monkeypatch):
    def boom():
        raise AssertionError("Variable read at parse time")

    monkeypatch.setattr(vpc_ecs, "_read_config_variable", boom)
    _operator()


def test_missing_config_key_is_named(config):
    config["value"] = json.dumps({k: v for k, v in CONFIG.items() if k != "security_group"})
    with pytest.raises(ValueError, match="security_group"):
        load_config()


def test_config_round_trip(config):
    assert load_config() == VpcEcsConfig(**CONFIG)


# --- register_task_definition ---------------------------------------------


def _described(image: str) -> dict:
    return {
        "taskDefinitionArn": TD_ARN,
        "family": "data-platform-jobs-dev",
        "revision": 7,
        "status": "ACTIVE",
        "requiresAttributes": [{"name": "x"}],
        "compatibilities": ["EC2", "FARGATE"],
        "registeredAt": "2026-12-08",
        "registeredBy": "arn:aws:sts::333022194791:assumed-role/x",
        "executionRoleArn": "arn:aws:iam::333022194791:role/data-platform-jobs-execution-dev",
        "networkMode": "awsvpc",
        "requiresCompatibilities": ["FARGATE"],
        "cpu": "1024",
        "memory": "4096",
        "containerDefinitions": [
            {"name": "job", "image": image, "secrets": [{"name": "A", "valueFrom": "arn"}]},
        ],
    }


@pytest.fixture
def ecs(config, monkeypatch):
    client = MagicMock(name="ecs")
    monkeypatch.setattr(vpc_ecs, "_ecs_client", lambda aws_conn_id, region: client)
    return client


@pytest.mark.parametrize("tag", ["", "latest", SHA[:-1], SHA.upper(), None])
def test_register_refuses_a_malformed_tag(ecs, tag):
    with pytest.raises(ValueError, match="image tag"):
        register_task_definition(tag)
    ecs.describe_task_definition.assert_not_called()
    ecs.register_task_definition.assert_not_called()


def test_register_reuses_a_matching_revision(ecs):
    ecs.describe_task_definition.return_value = {
        "taskDefinition": _described(f"{CONFIG['image_repository']}:{SHA}")
    }
    assert register_task_definition(SHA) == TD_ARN
    ecs.describe_task_definition.assert_called_once_with(taskDefinition="data-platform-jobs-dev")
    ecs.register_task_definition.assert_not_called()


def test_register_copies_the_latest_revision_with_only_the_image_changed(ecs):
    old = _described(f"{CONFIG['image_repository']}:bootstrap")
    ecs.describe_task_definition.return_value = {"taskDefinition": old}
    ecs.register_task_definition.return_value = {
        "taskDefinition": {"taskDefinitionArn": TD_ARN.replace(":7", ":8")}
    }

    assert register_task_definition(SHA) == TD_ARN.replace(":7", ":8")

    payload = ecs.register_task_definition.call_args.kwargs
    for read_only in (
        "taskDefinitionArn",
        "revision",
        "status",
        "requiresAttributes",
        "compatibilities",
        "registeredAt",
        "registeredBy",
    ):
        assert read_only not in payload
    assert payload["containerDefinitions"] == [
        {
            "name": "job",
            "image": f"{CONFIG['image_repository']}:{SHA}",
            "secrets": [{"name": "A", "valueFrom": "arn"}],
        }
    ]
    expected = {k: v for k, v in old.items() if k in payload and k != "containerDefinitions"}
    assert {k: v for k, v in payload.items() if k != "containerDefinitions"} == expected


def test_a_hung_step_gives_up_within_hours_not_months():
    """The provider's default waits 1,000,000 polls; a stuck task must fail the
    step well inside the run's window, before the next nightly run."""
    op = _operator()
    assert op.waiter_delay * op.waiter_max_attempts <= 4 * 60 * 60


def test_the_wait_ceiling_can_be_raised_per_step():
    op = _operator(waiter_max_attempts=2000)
    assert op.waiter_max_attempts == 2000


@pytest.mark.parametrize(
    "tamper",
    [
        {"executionRoleArn": "arn:aws:iam::333022194791:role/data-platform-jobs-execution-prod"},
        {"executionRoleArn": None},
        {"taskRoleArn": "arn:aws:iam::333022194791:role/anything"},
        {"family": "data-platform-jobs-prod"},
    ],
)
def test_register_refuses_a_revision_it_did_not_expect(ecs, tamper):
    """The newest revision is copied into every run. One registered by anyone
    but this environment (another environment's launcher, say) must stop the
    run, not be copied."""
    described = _described(f"{CONFIG['image_repository']}:bootstrap")
    for k, v in tamper.items():
        if v is None:
            described.pop(k, None)
        else:
            described[k] = v
    ecs.describe_task_definition.return_value = {"taskDefinition": described}
    with pytest.raises(ValueError, match="refusing to copy"):
        register_task_definition(SHA)
    ecs.register_task_definition.assert_not_called()


def test_missing_execution_role_in_config_is_named(config):
    config["value"] = json.dumps({k: v for k, v in CONFIG.items() if k != "execution_role_arn"})
    with pytest.raises(ValueError, match="execution_role_arn"):
        load_config()
