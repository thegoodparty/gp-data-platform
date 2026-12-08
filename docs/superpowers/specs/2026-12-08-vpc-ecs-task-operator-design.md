# Run Airflow steps inside our VPC with `VpcEcsTaskOperator`

Ticket: [DATA-2889: Election database sync to gp-api](https://app.clickup.com/t/90132012119/DATA-2889)
(option 4 in Hugh's comment).

## Why

`sync_election_api` copies the 16 `m_election_api__*` marts from Databricks into
the election Postgres database that gp-api reads. It reached the database
through the `gp-bastion` SSH host, which was stopped on 2026-11-20 as Airbyte
breach containment. The job has not run since 2026-11-19 and is auto-paused, so
the app serves an 11-19 copy.

We do not want an internet-facing host with SSH keys back in this path, and we
do not want to open the database to Astro's IPs through an NLB. Instead, the
work that touches Postgres runs as ECS Fargate tasks inside our own VPC. Astro
only launches and watches them.

The operator is meant to be the shared way for any Airflow job to reach a
private resource in our AWS account, not a one-off for this DAG. The election
sync is its first user.

## Goals

- `sync_election_api` runs green on its nightly schedule without the bastion,
  and the app's election tables match the marts.
- A reusable `VpcEcsTaskOperator` that any DAG can use to run a container
  command in our VPC's private subnets.
- The DAG keeps showing every individual step, so reruns, retries,
  visibility and monitoring work as they do today.
- The bastion can be retired from this path.

## Non-goals

- A dedicated Postgres role for the job. It keeps using the role it uses today
  (`gpuser`, from the `election_api_db` connection). That is a later change.
- Changing the sync's logic: specs, gates, FK handling, swap and drop are
  unchanged.
- Moving other DAGs onto the operator. They can follow once it exists.
- Restarting the bastion as a stopgap. That is Hugh's call, separate from this.

## Anti-goals

- Nothing internet-facing in front of the election database. No NLB, no
  public IP on the task, no SSH.
- No credential values in Terraform or Pulumi state, in the image, or in the
  repo.
- Not one opaque container that hides the run's steps from Airflow.

## Decided

### Name and shape of the operator

`VpcEcsTaskOperator`, a subclass of `EcsRunTaskOperator` from
`apache-airflow-providers-amazon` (already a dependency, `>=9.16.0,<10`). It is
shared, so it has no leading underscore and lives in a shared module, not in a
DAG file. It bakes in:

- `launch_type="FARGATE"`
- `network_configuration.awsvpcConfiguration` with the private subnets, the
  task security group and `assignPublicIp="DISABLED"`
- the cluster, task definition family and log configuration, so the task's
  CloudWatch log appears in the Airflow task log
- `deferrable=True`, so no Astro worker is held while a step runs
- `do_xcom_push=True`, so a step's last log line becomes its XCom value
- an AWS connection that assumes the launcher role (below)

A DAG passes only the container command (and, if needed, its own task
definition family).

### DAG shape for `sync_election_api`

The graph is unchanged: 16 table groups of
`build_staging >> load_staging >> build_indexes_and_fk >> quality_checks`,
the existing parent-to-child edges between `build_indexes_and_fk` tasks, the
`cutover_enabled` short circuit on `election_api_swap_enabled`, then `swap >>
drop_old`. Every task that touches Postgres becomes a `VpcEcsTaskOperator` and
runs one step per Fargate launch. `cutover_enabled` reads an Airflow Variable
and touches no database, so it stays a normal task.

The counts that pass between steps today (`loaded_count` to
`build_indexes_and_fk`, the staged count to `quality_checks`) travel as XCom.
The container prints its count as its final log line, and the next step
receives it as a command argument through templating.

Schedule, `max_consecutive_failed_dag_runs=5`, `max_active_runs=1`,
`catchup=False` and retries stay as they are.

Accepted cost: each step pays Fargate startup, roughly 30 to 90 seconds. Loads
run in parallel, so most of it overlaps. Expected to add 5 to 10 minutes on the
FK chain against a run of about an hour. The bastion tunnel capped loads at
about 18.5k rows/s, so the run may get faster overall. That is a guess to
measure, not a requirement.

### The container

One image, built from this repo, with a CLI entrypoint that runs one step:

    sync-election-api <step> [--table <group_id>] [--count <n>]

where `<step>` is `build-staging`, `load-staging`, `build-indexes-and-fk`,
`quality-checks`, `swap` or `drop-old`. It reuses
`include/custom_functions/election_api_utils.py`, `postgres_utils.py` and the
`TABLES` declarations. Those move or get imported so that the DAG and the
container share one definition of the table set. The image includes `pyarrow`,
since without it the Databricks read drops to about 15k rows/s.

The connection inside the VPC is direct: no SSH tunnel.

### Credentials

The container cannot read Airflow Connections. It reads two Secrets Manager
secrets per environment through its task role:

- the election database connection: the same host, database, user (`gpuser`)
  and password as the `election_api_db` connection (dev: `election_api_db`'s
  dev counterpart)
- the Databricks OAuth M2M client: the same service principal the DAG uses
  today through `databricks` / `databricks_dev`

The secret resources are created in IaC, and their values are put in by hand,
so they never pass through state. They are separate from gp-api's own secret,
so the two do not depend on each other.

Non-secret settings that are Airflow Variables today (`databricks_catalog`,
`election_api_source_schema`, `databricks_scopes`, host and HTTP path) are
passed to the container as environment overrides by the operator, so Airflow
stays the place to change them.

### Infrastructure, by repo

**omni** (Pulumi, `packages/gp-api/deploy`), per environment:

- an ECS cluster of our own, for data-platform jobs
- a task security group in VPC `vpc-0763fa52c32ebcf6a`, egress to all (it
  needs Databricks over HTTPS through the existing NAT gateways)
- a standalone ingress rule on the election DB security group allowing that
  security group on 5432 (prod `sg-03783e4adbbee87dc`, dev
  `sg-0b834a3f7b64950d0`). `election-db.ts` manages no rules on these groups,
  so these are standalone rules.
- outputs for the cluster ARN, the security group ID and the private subnet
  IDs (`subnet-053357b931f0524d4`, `subnet-0bb591861f72dcb7f`)

**gp-terraform-dataplatform**, per environment:

- **Launcher role** (`airflow-ecs-launcher-<env>`). It trusts the Astro
  workload identity through the existing `local.astro_assume_role_policy[env]`
  (prod `astro-exothermic-astronaut-9119`, dev `astro-galactian-element-5125`,
  gated by the per-env `sts:ExternalId`). It allows `ecs:RunTask`,
  `ecs:DescribeTasks` and `ecs:StopTask` scoped to our cluster and task
  definition families, `iam:PassRole` on the two roles below only, and
  CloudWatch Logs read on the task log group.
- **Execution role**: pull from the ECR repository and write to the log group.
- **Task role**: `secretsmanager:GetSecretValue` on that environment's two
  secrets only.
- the two Secrets Manager secrets (values by hand)
- the ECR repository and the log group
- the task definition, if it is kept in IaC (see "Left to the builder")

**gp-data-platform**:

- `VpcEcsTaskOperator`, with tests
- the container's CLI and Dockerfile, and a GitHub Actions workflow that builds
  and pushes the image to ECR, modeled on the existing `*-container.yml`
  workflows
- `sync_election_api` rewritten onto the operator, plus its docs
- the Airflow AWS connection and Variables for the operator in dev and prod

**ops**: the CI role that lets gp-data-platform's workflow push to ECR, if no
existing role covers it. `deploy/components/ci-roles.ts` already grants ECR
push to other repos.

### Rollout

1. Check and, if needed, update the dev election DB password, which was rotated
   during the incident.
2. Apply the infrastructure in dev. Put the secret values in by hand.
3. Run the DAG in dev with `election_api_swap_enabled` off (rehearsal: every
   staging table built and gated, no swap).
4. Run dev with the swap on, and compare the tables with the marts.
5. Repeat in prod. Watch the first prod run through the swap. A failed run
   leaves the 11-19 copy in place, but five failures auto-pause the DAG again.

## Confirmed in AWS (2026-12-08)

Checked read-only in account 333022194791, us-west-2:

- VPC `vpc-0763fa52c32ebcf6a` (`gp-master-api VPC`, 10.0.0.0/16).
- Private subnets `subnet-053357b931f0524d4` (us-west-2a) and
  `subnet-0bb591861f72dcb7f` (us-west-2b), no public IPs, each routing
  0.0.0.0/0 to its own active NAT gateway (`nat-0064901dfcc3f2363`,
  `nat-02575978c119cef12`).
- `election-api-db-develop` (`sg-0b834a3f7b64950d0`) and `election-api-db-prod`
  (`sg-03783e4adbbee87dc`) are both available on 5432, and both subnet groups
  use those two private subnets. Their 5432 ingress lists only security groups
  and 172.16.0.0/16 (the peered network), so a new task security group needs
  its own rule on each.
- No ECS cluster exists for this yet. Existing per-project clusters follow
  `<project>-<env>` (`ddhq-matcher-prod`, `serve-analyze-prod`, tagged
  `Project` and `Environment`), so ours are `data-platform-jobs-dev` and
  `data-platform-jobs-prod`, my call.
- Roles trusting Astro today: `gold-match-bedrock-<env>` and
  `gp-l2-voter-files-<env>`. The launcher role joins them.
- ECR has `gp-ai-projects`, `vpn-repo`, `gp-api` and `delegate-worker`. Ours is
  new.
- `gp-bastion` (`i-0fc4e47ecc50bbb10`) is stopped.

## Constraints

- Astro workers stay outside our VPC. Only the Fargate task reaches the DB.
- One VPC holds both dev and prod election DBs. Environments are separated by
  security group, role and secret, not by network.
- The DAG is the only writer to these tables. A rehearsal freezes all of them,
  so keep the rehearsal window short.
- The dev Astro deployment hibernates at 01:00 UTC. The 22:00 UTC schedule
  leaves about three hours.
- `District_Voter_Density`'s load is one roughly 53-minute transaction. A
  Fargate task must not have a timeout shorter than that.

## Left to the builder

- Module path for the operator, for example `include/operators/vpc_ecs.py`.
- Task CPU and memory. `load_staging` for `District_Voter_Density` is the
  heaviest step. Size from a dev run.
- Whether the task definition lives in Terraform with an image tag passed at
  run time, or the operator registers revisions. Prefer IaC with the tag as a
  container override, if the provider supports it cleanly.
- How the image tag is pinned per environment (Airflow Variable or a fixed tag
  per branch, matching how the existing pod images are pinned).
- Fargate platform version, and whether to use SOCI or a slim base image to cut
  startup time.
- Whether `cutover_enabled` stays an Astro task (expected: yes).
- How the shared table declarations are split between the DAG and the
  container's package.
