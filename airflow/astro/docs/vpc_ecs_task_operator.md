# VpcEcsTaskOperator

`include/operators/vpc_ecs.py`. Runs a container step as a Fargate task inside
our AWS VPC (`gp-master-api VPC`, account 333022194791, us-west-2), in its
private subnets with no public IP. Airflow only launches the task and watches
it.

## When to use it

Use it for a step that has to reach something private in that VPC, such as
the election database. Astro's workers are outside the VPC, and nothing in
the VPC is open to them.

Do not use it for a step Astro can already reach, such as Databricks, dbt
Cloud or a public API. A Fargate launch costs 30 to 90 seconds of startup,
and the image is one more thing to keep current.

## How a step starts

Airflow never calls `ecs:RunTask`. IAM has no condition key for a task's
subnets or security groups, so an identity allowed to run tasks could attach
another environment's security group and reach that environment's database.
Each environment has a launcher function instead (`data-platform-jobs-launcher-<env>`,
gp-terraform-dataplatform `vpc_ecs_jobs.tf`). It holds its own cluster,
private subnets, security group and Terraform-managed base task definition.
Astro's role can invoke only its own environment's launcher. After the start,
Airflow watches, stops and reads the task directly.

The launcher accepts four things and refuses anything else: the image sha, the
command, non-credential environment variables, and the `startedBy` key a retry
reattaches by. It pins the image by copying Terraform's own revision with only
the image changed. It reuses that copy for later steps on the same sha, and
never copies whatever revision is newest, so a Terraform apply is always the
recovery from a bad revision.

## What a DAG writes

```python
from include.operators.vpc_ecs import VpcEcsTaskOperator

VpcEcsTaskOperator(
    task_id="build_staging",
    command=["build-staging", "--table", "district"],
    environment={"AIRFLOW_VAR_DATABRICKS_CATALOG": "{{ var.value.databricks_catalog }}"},
)
```

`command` is the container's command, passed to its entry point.
`environment` adds environment variables for this run (not `AIRFLOW_CONN_*`,
which the launcher refuses). `image_tag` defaults to
`{{ var.value.vpc_ecs_image_tag }}` and must be a full 40-hex commit sha. All
three are templated.

Everything else is fixed:

- Fargate in the private subnets, `assignPublicIp` `DISABLED`, set by the
  launcher
- deferrable, so no worker is held while the step runs
- `reattach`: a retry picks up a task that is still running instead of starting
  a second one next to it
- the task stops if the Airflow task fails
- a step that has not finished after three hours fails (`waiter_max_attempts`, which a step can raise)
- the container's last log line is pushed as the task's XCom

### The last-line contract

A step returns a value by printing it as the last line of its log. The
operator pushes that line as XCom, and a later step reads it with
`{{ ti.xcom_pull(task_ids='...') }}`. The value is always a string. Print it
only after everything that logs, connection closes included, has finished. A
step that consumes a number should parse it strictly (`argparse` `type=int`),
so a missing upstream value (`None`) fails the step rather than turning into a
zero.

### Keeping the DAG and the image in step

The DAG runs from Astro's deploy of `main`, and the steps run from the image
`vpc_ecs_image_tag` pins. Both read the same `include/` code, but they ship
separately. The election sync passes a fingerprint of its sync code
(`ELECTION_API_CODE_FINGERPRINT`) to every step, and a step whose image holds
different code exits before it touches the database:

    This image's election sync code (...) is not the DAG's (...). Set
    vpc_ecs_image_tag to the image built from the commit Astro is running.

So after a merge that changes the sync code, bump `vpc_ecs_image_tag` to that
merge's sha (from the `vpc-jobs container` run summary) before the next run.
A run against a stale pin fails at its first step, and a table is never synced
with gates the DAG doesn't show.

Feature branches get no image, so an Astro-dev rehearsal of a branch that
changes `include/` needs that branch merged first, or an image built by hand.

## Credentials

The container cannot read Astro's connections. Code written against
`airflow.sdk` (`BaseHook.get_connection`, `Variable.get`) still works, because
the standalone Task SDK reads `AIRFLOW_CONN_<ID>` and `AIRFLOW_VAR_<NAME>`
environment variables:

- **Secrets** are Secrets Manager secrets, each holding one Airflow connection
  as JSON (`{"conn_type": "postgres", "host": ..., "login": ..., "password":
  ..., "schema": ...}`). The task definition injects each one as
  `AIRFLOW_CONN_<ID>`, read by the execution role at launch. Their values are
  put in by hand and never pass through Terraform.
- **Non-secret settings** are passed per run through `environment`, as
  `AIRFLOW_VAR_<NAME>`.

## Setup per Astro deployment

In the Environment Manager:

- **Connection `aws_vpc_ecs`** (Amazon Web Services). No key, only an extra:

  ```json
  {
    "role_arn": "arn:aws:iam::333022194791:role/airflow-ecs-launcher-<env>",
    "assume_role_kwargs": {"ExternalId": "<the deployment's ExternalId>"},
    "region_name": "us-west-2"
  }
  ```

  The deployment's workload identity assumes the launcher role, using the same
  ExternalId as the deployment's other AWS roles.

- **Variable `vpc_ecs_config`**, JSON, from gp-terraform-dataplatform's
  `vpc_ecs_jobs` output:

  ```json
  {
    "cluster": "data-platform-jobs-<env>",
    "launcher_function": "data-platform-jobs-launcher-<env>",
    "log_group": "/ecs/data-platform-jobs-<env>",
    "region": "us-west-2"
  }
  ```

  No network settings: the launcher holds those, and Airflow cannot pass them.

- **Variable `vpc_ecs_image_tag`**: the commit sha of the image to run. It is
  printed in the summary of the `vpc-jobs container` workflow run that pushed
  it.

## Reading a step's logs

The Airflow task log shows the container's CloudWatch log once the step ends.
While a step runs, or if Airflow's copy is cut short, read it in CloudWatch:
log group `/ecs/data-platform-jobs-<env>`, stream `job/job/<ECS task id>`. The
task id is the end of the `ecs_task_arn` XCom.

## Infrastructure

| What | Where |
| --- | --- |
| Cluster, task security group, election DB ingress | omni, `packages/gp-api/deploy/components/data-platform-jobs.ts` |
| Launcher function, task definition family, ECR repository, log group, secrets, Astro and execution roles | gp-terraform-dataplatform, `vpc_ecs_jobs.tf`, `lambdas/vpc_ecs_launcher/` |
| The role CI pushes the image with | ops, `deploy/components/ci-roles.ts` |
| Image | `airflow/vpc-jobs/`, built by `.github/workflows/vpc-jobs-container.yml` |

Today the image runs only the election sync's steps
(`include/custom_functions/election_api_steps.py`). A second job can share the
image by adding its own entry module, and the entry point then becomes part of
`command`. A job that needs a different network or other secrets gets its own
family and launcher. Choose when that job arrives.
