# VpcEcsTaskOperator and the election sync Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Run every Postgres step of `sync_election_api` as its own Fargate task inside the gp-master-api VPC, through a shared `VpcEcsTaskOperator`, so the sync no longer needs the bastion.

**Architecture:** Four repos. ops adds a narrow CI role that can push one ECR repository. gp-terraform-dataplatform adds the ECR repository, log group, secrets, roles and task definition family. omni adds the cluster, the task security group and the election DB ingress. gp-data-platform adds the operator, a one-step-per-launch CLI over the existing sync code, the image and its workflow, and rewires the DAG.

**Tech Stack:** Airflow 3.3 (Astro Runtime 3.3, Python 3.14), `apache-airflow-providers-amazon` 9.x `EcsRunTaskOperator`, `apache-airflow-task-sdk` 1.3.2, Terraform (AWS provider), Pulumi TypeScript (omni, ops), GitHub Actions.

**Spec:** `docs/superpowers/specs/2026-12-08-vpc-ecs-task-operator-design.md`

## Global Constraints

- AWS account 333022194791, region us-west-2.
- VPC `vpc-0763fa52c32ebcf6a`, private subnets `subnet-053357b931f0524d4` and `subnet-0bb591861f72dcb7f`, `assignPublicIp` `DISABLED`.
- Election DB security groups: dev `sg-0b834a3f7b64950d0`, prod `sg-03783e4adbbee87dc`, port 5432.
- Names, per `<env>` in `dev` / `prod`: cluster and task definition family `data-platform-jobs-<env>`, log group `/ecs/data-platform-jobs-<env>`, launcher role `airflow-ecs-launcher-<env>`, execution role `data-platform-jobs-execution-<env>`, secrets `data-platform-jobs/<env>/election-api-db` and `data-platform-jobs/<env>/databricks`. One ECR repository, `data-platform-jobs`. Container name `job`, awslogs stream prefix `job`.
- Tags: `Project = data-platform-jobs`, `Environment = <env>`.
- No credential value in Terraform or Pulumi state, the image, or the repo. Secrets are created empty and filled by hand.
- Postgres role stays `gpuser`, read from the existing connection values.
- No ticket ids or internal people's names in committed code or docs (both repos' CLAUDE.md). Ticket ids belong in branch names, PR titles and commit messages.
- Branches: `data-2889/vpc-ecs-task-operator` in every repo. PR titles `[DATA-2889] ...`.
- The DAG keeps every step visible: 16 groups × 4 steps, plus `swap` and `drop_old`.

## Review Focus

- **Stray log line after the count.** Library loggers write on connection close (`"Databricks connection closed"`, `"PostgreSQL connection closed"`). If one lands after the count, the next step reads a non-number. The CLI must print the count only after every connection has closed. Pinned in Task 2.
- **Missing or non-numeric upstream count.** If CloudWatch returns nothing, the template renders `None`. `--count None` must fail the step loudly, not run on a zero. Pinned in Task 2.
- **Retry while the previous Fargate task is still running.** Two `load_staging` tasks writing the same `_new` table would corrupt it. The operator sets `reattach=True` and `stop_task_on_failure=True`. Pinned in Task 3.
- **Image tag unset or malformed.** It must fail at the registration task, before any step launches. Pinned in Task 3.
- **Swap disabled.** In rehearsal mode `swap` and `drop_old` are skipped and no Fargate task launches for them, as today. Pinned in Task 4.

---

## Part A: gp-data-platform (PR #1492, this branch)

Run tests from `airflow/` with `uv run pytest`. Run mypy as CI does: `uv run mypy astro/dags astro/tests astro/include/custom_functions astro/include/reader astro/include/pipelines astro/include/operators`.

### Task 1: Move the table set out of the DAG file

**Files:**
- Create: `airflow/astro/include/custom_functions/election_api_tables.py`
- Modify: `airflow/astro/dags/sync_election_api.py` (move `MartSync`, `VOTER_DENSITY_K`, the `_dvd/_ztp/_pt_extra_checks` functions and `TABLES` out; import them back)
- Modify: `airflow/astro/tests/test_sync_election_api.py` (import from the new module)

**Interfaces:**
- Produces: `MartSync`, `TABLES: tuple[MartSync, ...]`, `TABLES_BY_GROUP: dict[str, MartSync]`, `VOTER_DENSITY_K` in `include.custom_functions.election_api_tables`. The module must not import `airflow.sdk.dag` or any operator, only what the container also has.

- [ ] **Step 1:** Add `test_tables_module_is_importable_without_the_dag` to `tests/test_sync_election_api.py`. It imports `include.custom_functions.election_api_tables` and asserts `len(TABLES) == 16`, that the group ids are unique, and that `"dags.sync_election_api" not in sys.modules` after the import, in a fresh interpreter (`subprocess.run([sys.executable, "-c", ...])`).
- [ ] **Step 2:** Run `uv run pytest astro/tests/test_sync_election_api.py -v`. Expected: the new test FAILS with ModuleNotFoundError.
- [ ] **Step 3:** Move the code. Pure move: no behavior change, and the docstrings and comments go with it.
- [ ] **Step 4:** Run `uv run pytest astro/tests -v` and mypy. Expected: all PASS, including the existing parents/FK and k-anonymity tests.
- [ ] **Step 5:** Commit: `Move the election sync table set into its own module`.

### Task 2: One-step CLI for the container

**Files:**
- Create: `airflow/astro/include/custom_functions/election_api_steps.py`
- Test: `airflow/astro/tests/test_election_api_steps.py`

**Interfaces:**
- Consumes: `TABLES_BY_GROUP`, `MartSync` (Task 1). Also the existing `election_api_utils` functions and `get_postgres_via_ssh`.
- Produces: `main(argv: list[str] | None = None) -> int`, run as `python -m include.custom_functions.election_api_steps <step> [--table <group_id>] [--count <n>]`. `<step>` is one of `build-staging`, `load-staging`, `build-indexes-and-fk`, `quality-checks`, `swap`, `drop-old`. On success the last line on stdout is the result: an integer for `load-staging` and `build-indexes-and-fk`, `ok` for the rest. The step bodies match today's DAG tasks (`_open_pg`, the `load_staging` query building with `databricks_catalog` and `election_api_source_schema` defaulting to `dbt`, and `extra_checks`).

- [ ] **Step 1: Write the failing tests.** `election_api_utils` is patched and the connection context manager stubbed.
  - `test_load_staging_prints_the_loaded_count_last`: the patched `bulk_insert_from_databricks` returns 1234, and a stub connection logs `"PostgreSQL connection closed"` on close. Assert that the last non-empty stdout line is `"1234"` and `main(...) == 0`.
  - `test_build_indexes_passes_the_count_and_prints_what_remains`: `--count 1234` reaches `apply_constraints(conn, spec, 1234)`, and the printed line is its return value.
  - `test_quality_checks_runs_the_extra_checks`: for `projected_turnout`, both `run_quality_checks` and the table's `extra_checks` get `staged_count=900`.
  - `test_count_that_is_not_a_number_fails`: `["build-indexes-and-fk", "--table", "district", "--count", "None"]` raises `SystemExit` with a non-zero code, and no Postgres connection is opened.
  - `test_unknown_table_fails` and `test_table_required_for_table_steps`: both give a non-zero exit.
  - `test_swap_runs_every_spec_in_table_order`: `swap_staging_into_target` receives `[t.spec for t in TABLES]`.
- [ ] **Step 2:** Run `uv run pytest astro/tests/test_election_api_steps.py -v`. Expected: FAIL, module missing.
- [ ] **Step 3:** Implement with `argparse`. Use `type=int` for `--count`, so `None` fails parsing. Configure `logging.basicConfig(stream=sys.stderr)` so log lines never share stdout with the result. Print the result with `print(..., flush=True)` after the `with` block has exited. CloudWatch interleaves stdout and stderr, so the ordering still matters even with the split streams.
- [ ] **Step 4:** Run the tests and mypy. Expected: PASS.
- [ ] **Step 5:** Commit: `Add a one-step CLI over the election sync`.

### Task 3: `VpcEcsTaskOperator` and per-run task definition registration

**Files:**
- Create: `airflow/astro/include/operators/__init__.py`, `airflow/astro/include/operators/vpc_ecs.py`
- Test: `airflow/astro/tests/test_vpc_ecs.py`
- Modify: `airflow/astro/requirements.txt` (`apache-airflow-providers-amazon[aiobotocore]>=9.16.0,<10.0.0`, since deferrable mode needs aiobotocore, which is not installed today), `airflow/pyproject.toml` (same extra), `uv.lock`
- Modify: `.github/workflows/airflow.yml` (add `astro/include/operators` to `mypy-targets`)

**Interfaces:**
- Produces:
  - `AWS_CONN_ID = "aws_vpc_ecs"`, `CONFIG_VARIABLE = "vpc_ecs_config"`, `IMAGE_TAG_VARIABLE = "vpc_ecs_image_tag"`.
  - `VpcEcsConfig`, a frozen dataclass with `cluster`, `subnets: list[str]`, `security_group`, `task_definition_family`, `log_group`, `region`, `image_repository`. Built by `load_config() -> VpcEcsConfig`, which parses the Variable's JSON and raises `ValueError` naming any missing key.
  - `register_task_definition(image_tag: str, aws_conn_id: str = AWS_CONN_ID) -> str`. It refuses a tag that is not 40 lowercase hex characters (`ValueError`). It reads the latest ACTIVE revision of the family, and returns its ARN if the `job` container's image is already `<image_repository>:<tag>`. Otherwise it registers a copy that changes only that image and returns the new ARN. Copy the fields `RegisterTaskDefinition` accepts and drop the read-only ones (`taskDefinitionArn`, `revision`, `status`, `requiresAttributes`, `compatibilities`, `registeredAt`, `registeredBy`).
  - `class VpcEcsTaskOperator(EcsRunTaskOperator)`, with `__init__(self, *, command: list[str], environment: dict[str, str] | None = None, task_definition: str, **kwargs)`. `task_definition` is templated, normally the XCom of the registration task. It sets `cluster`, `launch_type="FARGATE"`, `network_configuration` (`awsvpcConfiguration` with the subnets, `securityGroups=[security_group]`, `assignPublicIp="DISABLED"`), `overrides={"containerOverrides": [{"name": "job", "command": command, "environment": [{"name": k, "value": v} ...]}]}`, `awslogs_group`, `awslogs_region`, `awslogs_stream_prefix="job/job"`, `container_name="job"`, `aws_conn_id=AWS_CONN_ID`, `deferrable=True`, `do_xcom_push=True`, `reattach=True`, `stop_task_on_failure=True` and `waiter_delay=15`. The config is read from the Variable at execute time, not at parse time, so DAG parsing makes no Variable call.

- [ ] **Step 1: Write the failing tests.** Patch the Variable and use a stub ECS client.
  - `test_operator_runs_in_private_subnets_without_a_public_ip`
  - `test_operator_is_deferrable_and_pushes_the_last_log_line`: `deferrable`, `do_xcom_push`, `reattach` and `stop_task_on_failure` are all True.
  - `test_command_and_environment_reach_the_job_container`
  - `test_stream_prefix_matches_the_container_streams`: `awslogs_stream_prefix == "job/job"`, which makes `_get_logs_stream_name()` read `job/job/<task id>` from an ARN.
  - `test_config_is_not_read_at_parse_time`: constructing the operator with the Variable unset raises nothing.
  - `test_missing_config_key_is_named`
  - `test_register_refuses_a_malformed_tag`: `""`, `"latest"` and a 39-hex tag each raise ValueError, and no ECS call is made.
  - `test_register_reuses_a_matching_revision`
  - `test_register_copies_the_latest_revision_with_only_the_image_changed`: the registered payload equals the described one minus the read-only fields, with only `containerDefinitions[job].image` different.
- [ ] **Step 2:** Run the tests. Expected: FAIL, module missing.
- [ ] **Step 3:** Implement. Get the ECS client from `EcsHook(aws_conn_id=...).conn`.
- [ ] **Step 4:** Run `uv lock`, `uv sync`, the tests and mypy. Expected: PASS.
- [ ] **Step 5:** Commit: `Add VpcEcsTaskOperator for running steps inside our VPC`.

### Task 4: Rewire `sync_election_api` onto the operator

**Files:**
- Modify: `airflow/astro/dags/sync_election_api.py`
- Test: `airflow/astro/tests/dags/test_sync_election_api_dag.py` (new)

**Interfaces:**
- Consumes: `TABLES` (Task 1), the CLI contract (Task 2), and `VpcEcsTaskOperator`, `register_task_definition` and `IMAGE_TAG_VARIABLE` (Task 3).
- Produces: the DAG. The first task, `register_task_definition`, is a `@task` that returns the ARN for `{{ var.value.vpc_ecs_image_tag }}`. Every step is `VpcEcsTaskOperator(task_id=..., task_definition="{{ ti.xcom_pull(task_ids='register_task_definition') }}", command=[...], environment=RUN_ENV)`. `RUN_ENV` templates `AIRFLOW_VAR_DATABRICKS_CATALOG={{ var.value.databricks_catalog }}`, `AIRFLOW_VAR_ELECTION_API_SOURCE_SCHEMA={{ var.value.get('election_api_source_schema', 'dbt') }}` and `AIRFLOW_VAR_DATABRICKS_SCOPES={{ var.value.get('databricks_scopes', '') }}`. Counts pass on as `--count {{ ti.xcom_pull(task_ids='<group>.load_staging') }}`, and likewise from `build_indexes_and_fk` to `quality_checks`. `cutover_enabled` is unchanged. The `election-api-sync` queue is dropped, because no heavy work runs on the worker any more. Schedule, `max_consecutive_failed_dag_runs=5`, `max_active_runs=1`, `catchup=False` and retries are unchanged.

- [ ] **Step 1: Write the failing tests.** Load the DAG with `DagBag` the way the other tests in `tests/dags/` do.
  - `test_every_step_is_a_vpc_ecs_task`: each of the 64 group tasks plus `swap` and `drop_old` is a `VpcEcsTaskOperator`, and `cutover_enabled` and `register_task_definition` are not.
  - `test_task_count`: 16 × 4 + 4 = 68.
  - `test_fk_parent_edges_are_kept`: for each table and parent, `<parent>.build_indexes_and_fk` is upstream of `<table>.build_indexes_and_fk`.
  - `test_counts_flow_through_xcom`: the rendered command of `district.build_indexes_and_fk` contains `xcom_pull(task_ids='district.load_staging')`.
  - `test_swap_is_gated`: `swap` is downstream of `cutover_enabled`, and `cutover_enabled` is downstream of every `quality_checks`.
  - `test_rehearsal_skips_swap_and_drop`: `cutover_enabled`'s callable returns False when `election_api_swap_enabled` is unset or `"false"`.
  - `test_register_runs_before_any_step`
  - `test_no_task_uses_the_old_load_queue`
- [ ] **Step 2:** Run the tests. Expected: FAIL.
- [ ] **Step 3:** Implement. Update the module docstring: the Connections, Variables and Worker queue sections now describe `aws_vpc_ecs`, `vpc_ecs_config` and `vpc_ecs_image_tag`, and say that the bastion and the queue are gone. Drop the "ceiling is the bastion tunnel" paragraph's claim, or mark it as pre-VPC.
- [ ] **Step 4:** Run `uv run pytest astro/tests -v` and mypy. Expected: PASS.
- [ ] **Step 5:** Commit: `Run the election sync's steps as Fargate tasks in our VPC`.

### Task 5: The image and its workflow

**Files:**
- Create: `airflow/vpc-jobs/Dockerfile`, `airflow/vpc-jobs/requirements.txt`
- Create: `.github/workflows/vpc-jobs-container.yml`
- Build context: `airflow/astro`. The Dockerfile copies only `include/`, so no `.dockerignore` is needed.

**Interfaces:**
- Produces: the image `333022194791.dkr.ecr.us-west-2.amazonaws.com/data-platform-jobs:<40-hex sha>`, pushed on `main` only. Entry point: `python -m include.custom_functions.election_api_steps`. The ECS command override supplies the arguments.

- [ ] **Step 1:** `requirements.txt` pins `apache-airflow-task-sdk==1.3.2`, plus the versions `uv.lock` resolves for `databricks-sql-connector`, `databricks-sdk`, `psycopg2-binary`, `numpy`, `pyarrow`, `paramiko` and `sshtunnel`. Add a comment that it must follow `uv.lock`.
- [ ] **Step 2:** The Dockerfile uses `python:3.14-slim`, a non-root user and `WORKDIR /app`, copies `include/` to `/app/include`, sets `ENV PYTHONPATH=/app` and `ARG/ENV GIT_SHA`, and has `ENTRYPOINT ["python", "-m", "include.custom_functions.election_api_steps"]`.
- [ ] **Step 3:** The workflow runs on `pull_request` and on `push` to `main`, for paths `airflow/vpc-jobs/**`, `airflow/astro/include/**` and itself.
  - On a pull request it builds `linux/amd64` without pushing, then runs the built image with `--help` and expects exit 0. That catches a missing import.
  - On `main` it also runs `aws-actions/configure-aws-credentials@v5` with `role-to-assume: ${{ vars.DATA_PLATFORM_ECR_PUSH_ROLE_ARN }}` (permissions `id-token: write`), logs in with `aws-actions/amazon-ecr-login@v2`, and pushes `:${{ github.sha }}`. No `latest` tag: the DAG pins a sha.
  - It copies the gold-match workflow's concurrency block.
- [ ] **Step 4:** Verify with `docker build` and `docker run --rm <img> --help` if Docker is available; otherwise the PR's workflow run is the check. Expected: usage text and exit 0.
- [ ] **Step 5:** Commit: `Build the data-platform-jobs image for in-VPC steps`.

### Task 6: Operator docs

**Files:**
- Create: `airflow/astro/docs/vpc_ecs_task_operator.md`

- [ ] **Step 1:** Write the page:
  - when to use the operator (a step that must reach a private resource in the VPC) and when not to (anything Astro can reach directly)
  - the Astro setup per deployment: the `aws_vpc_ecs` connection with `role_arn` and ExternalId, and the `vpc_ecs_config` JSON with every key
  - how image pinning works
  - the last-line XCom contract
  - how to read a step's logs
- [ ] **Step 2:** Commit: `Document VpcEcsTaskOperator`.

---

## Part B: ops (`data-2889/vpc-ecs-task-operator`)

### Task 7: A narrow ECR push role for gp-data-platform

**Files:**
- Modify: `deploy/components/ci-roles/policies.ts` (add `githubActionsDataPlatformEcrPushTrust`, `githubActionsDataPlatformEcrPush` and `DATA_PLATFORM_ECR_PUSH_ROLE_NAME = "github-actions-data-platform-ecr-push"`)
- Modify: `deploy/components/ci-roles.ts` (create the role with an inline policy named `DataPlatformEcrPush`, a description and `maxSessionDuration: 3600`)
- Modify: `docs/deploy-role-trust.md` (record the exception under "One deploy role, one pull-request role": the shared deploy role is admin, and this repo needs only ECR push)
- Test: `deploy/ci-roles-data-platform-ecr-push.test.ts`

**Interfaces:**
- Produces: role ARN `arn:aws:iam::333022194791:role/github-actions-data-platform-ecr-push`. The trust uses `StringEquals` on `sub` = `repo:thegoodparty/gp-data-platform:ref:refs/heads/main`, `job_workflow_ref` = `thegoodparty/gp-data-platform/.github/workflows/vpc-jobs-container.yml@refs/heads/main` and `aud` = `sts.amazonaws.com`. The policy allows `ecr:GetAuthorizationToken` on `*` and the push actions (`BatchCheckLayerAvailability`, `InitiateLayerUpload`, `UploadLayerPart`, `CompleteLayerUpload`, `PutImage`, `BatchGetImage`) on `arn:aws:ecr:us-west-2:333022194791:repository/data-platform-jobs` only.

- [ ] **Step 1: Write the failing tests**, in the style of `ci-roles-plan.test.ts`:
  - `trusts exactly gp-data-platform's main ref and container workflow`
  - `uses no wildcard subject and no StringLike`
  - `grants push on the one repository and nothing else`: every non-`GetAuthorizationToken` statement's Resource equals the repo ARN.
  - `does not allow deleting images or repositories`
- [ ] **Step 2:** Run `npm test`. Expected: the new tests FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run `npm test` and `npx tsc --noEmit`. Expected: PASS.
- [ ] **Step 5:** Commit, push, and open `[DATA-2889] Add an ECR push role for gp-data-platform's in-VPC jobs image`.

---

## Part C: gp-terraform-dataplatform (`data-2889/vpc-ecs-task-operator`)

### Task 8: ECR, logs, secrets, roles and the task definition family

**Files:**
- Create: `vpc_ecs_jobs.tf`
- Modify: `outputs.tf` (`vpc_ecs_jobs`: per env, the launcher role ARN, family, log group and repository URL)
- Modify: `README.md` (a section in the style of the CDC one: what Terraform manages, what stays by hand and why, and the order)

**Interfaces:**
- Consumes: `local.astro_workload_identities` and `local.astro_assume_role_policy`. The cluster ARN is built by name, `arn:aws:ecs:us-west-2:${account}:cluster/data-platform-jobs-${env}`, so this repo does not wait on omni's apply.
- Produces, per env:
  - `aws_ecr_repository.data_platform_jobs`: one repository, immutable tags, scan on push, and a lifecycle rule keeping the last 50 images.
  - `aws_cloudwatch_log_group`: `/ecs/data-platform-jobs-<env>`, 90 days.
  - `aws_secretsmanager_secret`: two per env, with no `aws_secretsmanager_secret_version`.
  - The execution role. It trusts `ecs-tasks.amazonaws.com`, pulls from the repository, writes to the log group, and has `secretsmanager:GetSecretValue` on that env's two secret ARNs only.
  - The launcher role, `airflow-ecs-launcher-<env>`, with the Astro trust. It allows `ecs:RunTask` on `task-definition/data-platform-jobs-<env>:*` with the `ecs:cluster` condition set to the cluster ARN, and `ecs:DescribeTasks` and `ecs:StopTask` on `task/data-platform-jobs-<env>/*`. It also allows `ecs:DescribeTaskDefinition` and `ecs:RegisterTaskDefinition` on `*` (neither supports resource scoping), `ecs:TagResource` with the `ecs:CreateAction` condition, `iam:PassRole` on the execution role only with `iam:PassedToService = ecs-tasks.amazonaws.com`, and `logs:GetLogEvents` and `logs:FilterLogEvents` on the log group.
  - `aws_ecs_task_definition`: family `data-platform-jobs-<env>`, `FARGATE`, `awsvpc`, `cpu = 1024`, `memory = 4096` (my call; size from the dev run), and no task role. One container `job` with a placeholder image `<repo>:bootstrap`, `secrets` mapping `AIRFLOW_CONN_ELECTION_API_DB` and `AIRFLOW_CONN_DATABRICKS` to the two secret ARNs, `environment` `AIRFLOW_VAR_DATABRICKS_CONN_ID=databricks` and `AIRFLOW_VAR_ELECTION_API_BASTION_CONN_ID=""`, and `awslogs` with group, region and `awslogs-stream-prefix = job`. Set `lifecycle { ignore_changes = [container_definitions] }` only if the plan shows drift from Airflow-registered revisions. It should not: Terraform tracks its own revision.

- [ ] **Step 1:** Write the file. Keep comments to the why, per the repo's CLAUDE.md.
- [ ] **Step 2:** Run `terraform fmt -check` and `terraform validate`, if Terraform is installed. Otherwise the PR's `tf-plan` job is the check. Expected: the plan adds only these resources and changes nothing existing.
- [ ] **Step 3:** Commit, push, and open `[DATA-2889] Add in-VPC job infrastructure for Airflow`. In the PR body, paste the plan summary from CI.

---

## Part D: omni (`data-2889/vpc-ecs-task-operator`)

### Task 9: The cluster, task security group and election DB ingress

**Files:**
- Create: `packages/gp-api/deploy/components/data-platform-jobs.ts`
- Modify: `packages/gp-api/deploy/index.ts` (call it beside `createElectionDb(environment)`, dev and prod stacks only, and export `dataPlatformJobsSecurityGroupId`)
- Modify: `packages/gp-api/deploy/AGENTS.md` (a key-files row)
- Test: `packages/gp-api/deploy/components/data-platform-jobs.test.ts`

**Interfaces:**
- Produces: `dataPlatformJobsSettings(environment: 'dev' | 'prod')`, which returns `{ clusterName, securityGroupName, electionDbSecurityGroupId }` using the Global Constraints values, and `createDataPlatformJobs(environment, vpcId)`. That creates an `aws.ecs.Cluster` with Container Insights on and the Project and Environment tags, an `aws.ec2.SecurityGroup` with no ingress and egress `0.0.0.0/0`, and an `aws.vpc.SecurityGroupIngressRule` on the election DB group, port 5432, `referencedSecurityGroupId` set to the task SG. Standalone, because `election-db.ts` manages no rules.

- [ ] **Step 1:** Write the vitest test `the jobs reach only their own environment's election db`: dev maps to `sg-0b834a3f7b64950d0` and prod to `sg-03783e4adbbee87dc`, and the cluster name is `data-platform-jobs-<env>`.
- [ ] **Step 2:** Run `npx vitest run deploy/components/data-platform-jobs.test.ts` from `packages/gp-api`. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run the test and `npx tsc --noEmit -p packages/gp-api/deploy`, or the repo's equivalent type check. Expected: PASS. The PR's `infra diff dev` should show only the three new resources.
- [ ] **Step 5:** Commit, push, and open `[DATA-2889] Add the data-platform-jobs ECS cluster and election DB access`.

---

## Part E: Rollout (by hand, after the PRs merge)

### Task 10: Dev, then prod

Order matters. ops and gp-terraform-dataplatform apply before gp-data-platform's `main` push, or the image push fails.

- [ ] Apply ops, gp-terraform-dataplatform and omni dev. Set the gp-data-platform repo variable `DATA_PLATFORM_ECR_PUSH_ROLE_ARN`.
- [ ] Fill `data-platform-jobs/dev/election-api-db` and `.../databricks` by hand, as Airflow connection JSON, copying today's Astro connection values. Check the dev DB password first, since it was rotated during the incident.
- [ ] Merge gp-data-platform. The workflow pushes `data-platform-jobs:<sha>`.
- [ ] In Astro dev, add the `aws_vpc_ecs` connection, the `vpc_ecs_config` Variable (from the Terraform and omni outputs) and `vpc_ecs_image_tag=<sha>`. Leave `election_api_swap_enabled` off.
- [ ] Trigger a dev rehearsal and watch it to green. Record the step timings and peak memory in the PR, then size CPU and memory.
- [ ] Turn the dev swap on, run again, and compare the table counts with the marts.
- [ ] Repeat for prod: secrets, Astro setup, unpause, then watch the first run through `swap`.
