"""Run a container step inside our AWS VPC, from Airflow.

Astro's workers sit outside our VPC. A step that has to reach a private
resource there (the election database, say) runs as a Fargate task in the
VPC's private subnets instead, and Airflow only starts and watches it.

Airflow cannot start the task itself. IAM has no condition key for a task's
subnets or security groups, so an identity allowed `ecs:RunTask` could attach
any environment's security group. Each environment has a launcher function
(gp-terraform-dataplatform, `vpc_ecs_jobs.tf`) that holds its own cluster,
network placement and Terraform-managed base revision, and pins the image.
`VpcEcsTaskOperator` is `EcsRunTaskOperator` with only the start replaced by a
call to that function. Reattaching, deferring, stopping on failure and
the provider's; the result is the step's last `RESULT` line.

A DAG passes a command. The image is the one CI built from this same
`include/` tree: its tag is that tree's digest (`include/vpc_jobs/image_tag.py`),
so there is no image Variable to keep in step. The rest comes from Astro:

- the `aws_vpc_ecs` connection, which assumes the launcher role in our account
- the `vpc_ecs_config` Variable: cluster, launcher function, log group, region

See `docs/vpc_ecs_task_operator.md`.
"""

import json
import re
import time
from dataclasses import dataclass, fields
from typing import Any

from airflow.providers.amazon.aws.hooks.lambda_function import LambdaHook
from airflow.providers.amazon.aws.hooks.logs import AwsLogsHook
from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator
from airflow.providers.amazon.aws.utils import validate_execute_complete_event
from airflow.providers.common.compat.sdk import AirflowException
from airflow.sdk import Variable
from include.vpc_jobs.image_tag import image_tag as include_digest

AWS_CONN_ID = "aws_vpc_ecs"
CONFIG_VARIABLE = "vpc_ecs_config"

# The one container in every data-platform-jobs task definition. Its awslogs
# stream prefix is also `job`, so streams are named job/job/<task id>.
CONTAINER_NAME = "job"
STREAM_PREFIX = f"{CONTAINER_NAME}/{CONTAINER_NAME}"

_DIGEST = re.compile(r"[0-9a-f]{64}")

# A step marks its result, because a library can log after it (the Databricks
# connector does, at interpreter shutdown). Must match the steps' prefix.
RESULT_PREFIX = "RESULT "
# How far back from the end of the log to look for it.
_RESULT_TAIL = 200
# CloudWatch can answer a read from the end with an empty page (and a token)
# while the stream holds events, or lag a few seconds behind the container's
# exit. The read follows the token back, and re-reads a few times before it
# calls the result missing.
_RESULT_READ_ATTEMPTS = 4
_RESULT_READ_WAIT_SECONDS = 5
_RESULT_PAGES_PER_READ = 10


def _logs_client(op: "VpcEcsTaskOperator"):
    return AwsLogsHook(aws_conn_id=op.aws_conn_id, region_name=op.resolve_awslogs_region()).conn


@dataclass(frozen=True)
class VpcEcsConfig:
    cluster: str
    launcher_function: str
    log_group: str
    region: str


def _read_config_variable() -> str:
    return Variable.get(CONFIG_VARIABLE)


def load_config() -> VpcEcsConfig:
    """The deployment's settings, from the `vpc_ecs_config` Variable's JSON."""
    raw = json.loads(_read_config_variable())
    missing = [f.name for f in fields(VpcEcsConfig) if f.name not in raw]
    if missing:
        raise ValueError(f"Variable {CONFIG_VARIABLE} is missing: {', '.join(missing)}")
    return VpcEcsConfig(**{f.name: raw[f.name] for f in fields(VpcEcsConfig)})


class VpcEcsTaskOperator(EcsRunTaskOperator):
    """Run `command` in the `job` container, as a Fargate task in our VPC.

    The container's last `RESULT` line is the task's XCom value. Deferrable, so no
    Astro worker is held while the step runs. `reattach` makes a retry pick up
    a still-running task instead of starting a second one beside it.
    """

    # command and environment carry the upstream counts and per-run Variables,
    # so they are rendered before the launcher sees them.
    template_fields = (*EcsRunTaskOperator.template_fields, "image_tag", "command", "environment")

    def __init__(
        self,
        *,
        command: list[str],
        image_tag: str | None = None,
        environment: dict[str, str] | None = None,
        **kwargs: Any,
    ) -> None:
        # Computed at parse time from the include/ Astro deployed, which is
        # the code this DAG is; CI pushed the image under the same digest.
        self.image_tag = image_tag if image_tag is not None else include_digest()
        self.command = command
        self.environment = environment or {}
        kwargs.setdefault("aws_conn_id", AWS_CONN_ID)
        kwargs.setdefault("waiter_delay", 15)
        # The provider waits a million polls (months) by default, so a hung
        # task would sit deferred until someone noticed. Three hours clears the
        # longest step (a ~53-minute load) with room; raise it per step if a
        # job needs longer.
        kwargs.setdefault("waiter_max_attempts", 3 * 60 * 60 // kwargs["waiter_delay"])
        super().__init__(
            # The launcher chooses the revision; the provider only logs this.
            task_definition="data-platform-jobs (pinned by the launcher)",
            # Filled from the Variable at execute time, so parsing reads nothing.
            cluster="",
            launch_type="FARGATE",
            # Shown in the task's rendered fields; what the launcher receives
            # is built from command and environment in _start_task.
            overrides={"containerOverrides": [{"name": CONTAINER_NAME, "command": command}]},
            container_name=CONTAINER_NAME,
            awslogs_stream_prefix=STREAM_PREFIX,
            deferrable=True,
            do_xcom_push=True,
            reattach=True,
            stop_task_on_failure=True,
            **kwargs,
        )

    def _apply_config(self) -> None:
        config = load_config()
        self.cluster = config.cluster
        self.region_name = config.region
        self.awslogs_group = config.log_group
        self.awslogs_region = config.region
        self._launcher_function = config.launcher_function

    def _invoke_launcher(self, payload: dict[str, Any]) -> dict[str, Any]:
        hook = LambdaHook(aws_conn_id=self.aws_conn_id, region_name=self.region_name)
        response = hook.invoke_lambda(
            function_name=self._launcher_function,
            invocation_type="RequestResponse",
            payload=json.dumps(payload),
        )
        body = json.loads(response["Payload"].read() or b"null")
        if response.get("FunctionError"):
            message = body.get("errorMessage") if isinstance(body, dict) else body
            raise RuntimeError(f"launcher {self._launcher_function} failed: {message}")
        return body

    def _start_task(self) -> None:
        """Replaces the provider's RunTask call: the launcher starts the task."""
        if not isinstance(self.image_tag, str) or not _DIGEST.fullmatch(self.image_tag):
            raise ValueError(f"image tag must be a 64-hex include/ digest, got {self.image_tag!r}")
        result = self._invoke_launcher(
            {
                "image_tag": self.image_tag,
                # The same key reattach looks the task up by on a retry.
                "started_by": self._started_by,
                "command": self.command,
                "environment": dict(self.environment),
            }
        )
        self.arn = result["task_arn"]
        self.log.info("ECS task started by %s: %s", self._launcher_function, self.arn)

    def execute(self, context):
        self._apply_config()
        return super().execute(context)

    def execute_complete(self, context, event=None):
        # A deferred task resumes on a fresh operator instance, which has not
        # seen execute(); it reads the log group to fetch the result.
        self._apply_config()
        # The provider's own completion returns the single newest log line,
        # which a library logging after the step's result can displace. Do
        # what it does up to that point, then read the result here.
        validated = validate_execute_complete_event(event)
        if validated["status"] != "success":
            raise AirflowException(f"Error in task execution: {validated}")
        self.arn = validated["task_arn"]
        self.cluster = validated["cluster"]
        self._after_execution()
        return self._read_result()

    def _read_result(self) -> str:
        for attempt in range(_RESULT_READ_ATTEMPTS):
            if attempt:
                time.sleep(_RESULT_READ_WAIT_SECONDS)
            result = self._find_result(self._tail_messages())
            if result is not None:
                return result
            self.log.info("No %s line in the log yet (read %d)", RESULT_PREFIX.strip(), attempt + 1)
        raise RuntimeError(
            f"step finished without a {RESULT_PREFIX.strip()} line in the last {_RESULT_TAIL} log lines "
            f"of {self._get_logs_stream_name()}"
        )

    def _tail_messages(self) -> list[str]:
        """The stream's last `_RESULT_TAIL` messages, newest first, following
        the backward token past empty pages until the start of the stream."""
        client = _logs_client(self)
        messages: list[str] = []
        token = None
        for _ in range(_RESULT_PAGES_PER_READ):
            kwargs: dict[str, Any] = {
                "logGroupName": self.awslogs_group,
                "logStreamName": self._get_logs_stream_name(),
                "startFromHead": False,
                "limit": _RESULT_TAIL - len(messages),
            }
            if token:
                kwargs["nextToken"] = token
            page = client.get_log_events(**kwargs)
            messages.extend(e["message"].rstrip("\n") for e in reversed(page["events"]))
            nxt = page.get("nextBackwardToken")
            if len(messages) >= _RESULT_TAIL or not nxt or nxt == token:
                break
            token = nxt
        return messages[:_RESULT_TAIL]

    @staticmethod
    def _find_result(newest_first: list[str]) -> str | None:
        for message in newest_first:
            if message.startswith(RESULT_PREFIX):
                return message.removeprefix(RESULT_PREFIX)
        return None
