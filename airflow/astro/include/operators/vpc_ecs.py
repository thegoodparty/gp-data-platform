"""Run a container step inside our AWS VPC, from Airflow.

Astro's workers sit outside our VPC. A step that has to reach a private
resource there (the election database, say) runs as a Fargate task in the
VPC's private subnets instead, and Airflow only launches and watches it.
`VpcEcsTaskOperator` is `EcsRunTaskOperator` with those network defaults
baked in. A DAG passes a command, and the rest comes from Astro:

- the `aws_vpc_ecs` connection, which assumes the launcher role in our account
- the `vpc_ecs_config` Variable: cluster, subnets, security group, task
  definition family, log group, region and image repository
- the `vpc_ecs_image_tag` Variable: the image commit to run

The task definition family is Terraform's, with a placeholder image. ECS cannot
override an image per run, so `register_task_definition` copies the family's
latest revision with the pinned image, once per DAG run, and every step uses
that revision.

See `docs/vpc_ecs_task_operator.md`.
"""

import json
import re
from dataclasses import dataclass, fields
from typing import Any

from airflow.providers.amazon.aws.hooks.ecs import EcsHook
from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator
from airflow.sdk import Variable

AWS_CONN_ID = "aws_vpc_ecs"
CONFIG_VARIABLE = "vpc_ecs_config"
IMAGE_TAG_VARIABLE = "vpc_ecs_image_tag"

# The one container in every data-platform-jobs task definition. Its awslogs
# stream prefix is also `job`, so streams are named job/job/<task id>.
CONTAINER_NAME = "job"
STREAM_PREFIX = f"{CONTAINER_NAME}/{CONTAINER_NAME}"

_SHA = re.compile(r"[0-9a-f]{40}")

# Returned by DescribeTaskDefinition, refused by RegisterTaskDefinition.
_READ_ONLY_FIELDS = (
    "taskDefinitionArn",
    "revision",
    "status",
    "requiresAttributes",
    "compatibilities",
    "registeredAt",
    "registeredBy",
    "deregisteredAt",
)


@dataclass(frozen=True)
class VpcEcsConfig:
    cluster: str
    subnets: list[str]
    security_group: str
    task_definition_family: str
    log_group: str
    region: str
    image_repository: str
    # The only execution role a revision of this family may carry.
    execution_role_arn: str


def _read_config_variable() -> str:
    return Variable.get(CONFIG_VARIABLE)


def load_config() -> VpcEcsConfig:
    """The deployment's VPC settings, from the `vpc_ecs_config` Variable's JSON."""
    raw = json.loads(_read_config_variable())
    missing = [f.name for f in fields(VpcEcsConfig) if f.name not in raw]
    if missing:
        raise ValueError(f"Variable {CONFIG_VARIABLE} is missing: {', '.join(missing)}")
    return VpcEcsConfig(**{f.name: raw[f.name] for f in fields(VpcEcsConfig)})


def _ecs_client(aws_conn_id: str, region: str):
    return EcsHook(aws_conn_id=aws_conn_id, region_name=region).conn


def register_task_definition(image_tag: str | None, aws_conn_id: str = AWS_CONN_ID) -> str:
    """The ARN of a revision of the family that runs `image_tag`.

    Reuses the latest revision when it already runs that image, and otherwise
    registers a copy of it that changes only the image. The tag must be a full
    40-hex commit sha, so a mutable or partial tag never reaches ECS.
    """
    if not isinstance(image_tag, str) or not _SHA.fullmatch(image_tag):
        raise ValueError(
            f"{IMAGE_TAG_VARIABLE} must be a 40-hex commit sha (the image tag CI pushes), got {image_tag!r}"
        )
    config = load_config()
    image = f"{config.image_repository}:{image_tag}"
    client = _ecs_client(aws_conn_id, config.region)

    latest = client.describe_task_definition(taskDefinition=config.task_definition_family)["taskDefinition"]
    _check_revision(latest, config)
    containers = latest["containerDefinitions"]
    if all(c["image"] == image for c in containers if c["name"] == CONTAINER_NAME):
        return latest["taskDefinitionArn"]

    payload = {k: v for k, v in latest.items() if k not in _READ_ONLY_FIELDS}
    payload["containerDefinitions"] = [
        {**c, "image": image} if c["name"] == CONTAINER_NAME else c for c in containers
    ]
    registered = client.register_task_definition(**payload)
    return registered["taskDefinition"]["taskDefinitionArn"]


def _check_revision(revision: dict[str, Any], config: VpcEcsConfig) -> None:
    """Refuse to copy a revision this environment did not produce.

    Every run copies the family's newest revision, so one registered by anyone
    else (another environment's launcher, a hand edit) would otherwise carry
    into every run that follows. Terraform's revisions and this function's own
    copies always carry the family's execution role and no task role.
    """
    problems = []
    if revision.get("family") != config.task_definition_family:
        problems.append(f"family {revision.get('family')!r}")
    if revision.get("executionRoleArn") != config.execution_role_arn:
        problems.append(f"execution role {revision.get('executionRoleArn')!r}")
    if revision.get("taskRoleArn"):
        problems.append(f"task role {revision['taskRoleArn']!r}")
    if problems:
        raise ValueError(
            f"refusing to copy {revision.get('taskDefinitionArn')}: unexpected {', '.join(problems)}. "
            "Re-apply gp-terraform-dataplatform to register a clean revision."
        )


class VpcEcsTaskOperator(EcsRunTaskOperator):
    """Run `command` in the `job` container, as a Fargate task in our VPC.

    The container's last log line is the task's XCom value. Deferrable, so no
    Astro worker is held while the step runs. `reattach` makes a retry pick up
    a still-running task instead of starting a second one beside it.
    """

    def __init__(
        self,
        *,
        command: list[str],
        task_definition: str,
        environment: dict[str, str] | None = None,
        **kwargs: Any,
    ) -> None:
        container: dict[str, Any] = {"name": CONTAINER_NAME, "command": command}
        if environment:
            container["environment"] = [{"name": k, "value": v} for k, v in environment.items()]
        kwargs.setdefault("aws_conn_id", AWS_CONN_ID)
        kwargs.setdefault("waiter_delay", 15)
        # The provider waits a million polls (months) by default, so a hung
        # task would sit deferred until someone noticed. Three hours clears the
        # longest step (a ~53-minute load) with room; raise it per step if a
        # job needs longer.
        kwargs.setdefault("waiter_max_attempts", 3 * 60 * 60 // kwargs["waiter_delay"])
        super().__init__(
            task_definition=task_definition,
            # Filled from the Variable at execute time, so parsing reads nothing.
            cluster="",
            launch_type="FARGATE",
            overrides={"containerOverrides": [container]},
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
        self.network_configuration = {
            "awsvpcConfiguration": {
                "subnets": config.subnets,
                "securityGroups": [config.security_group],
                "assignPublicIp": "DISABLED",
            }
        }

    def execute(self, context):
        self._apply_config()
        return super().execute(context)

    def execute_complete(self, context, event=None):
        # A deferred task resumes on a fresh operator instance, which has not
        # seen execute(); it reads the log group to fetch the last line.
        self._apply_config()
        return super().execute_complete(context, event)
