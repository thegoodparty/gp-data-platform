"""
## Sync election-api marts from Databricks to PostgreSQL

Builds a complete staging copy of every election-api Postgres table from its
dbt mart in Databricks, then swaps the entire set into place in one atomic
transaction. Each table is one task group with the same build lifecycle.

Every step runs as its own Fargate task inside our AWS VPC, through
`VpcEcsTaskOperator` (`include/operators/vpc_ecs.py`), because the election
database is private and Astro's workers are outside the VPC. Each task runs the
matching command of `include/custom_functions/election_api_steps.py`; a step's
row count is the last line of its log, so it reaches the next step as XCom.
Every step starts through its environment's launcher function, which chooses
the network. The image is the one CI built from this same `include/` tree,
tagged with its digest, so nothing has to be bumped after a merge. Each step
also checks that its image holds exactly this DAG's code, and refuses to run
otherwise; just after a merge that happens until CI has pushed the new image.

1. **build_staging** — drop & recreate `staging."<Table>_new"` LIKE the live
   target (no indexes — fast bulk-insert).
2. **load_staging** — stream the source mart from Databricks into staging.
   The column list is the live table's own columns, so the mart must publish
   every one of them, with matching names and types — there is no per-table
   column mapping, row transform, or exclusion list in this DAG. A live column
   the mart lacks fails the load; a new live column whose data the mart already
   publishes starts flowing automatically. Adding a column therefore lands
   mart-side first, then in Postgres.
3. **build_indexes_and_fk** — add PK, indexes, and FK constraints, generated
   from the table's declarative spec. Cross-table FKs reference the sibling
   STAGING table, so the staging set is self-contained and validates against
   its own vintage.
4. **quality_checks** — gate the swap on generic count / id-overlap /
   NULL-probe floors plus optional per-table extras.

Once every table's quality gate is green, a single **swap** task renames the
whole set in atomically (live -> `_old`, `_new` -> live, all indexes and
constraints renamed to canonical Prisma names; constraints follow their
tables through the renames, so the fresh vintage's FKs arrive pointing at
fresh siblings and the old vintage's leave with it). No child rows are ever
mutated and the API only ever sees one complete, referentially consistent
vintage. **drop_old** then drops the renamed-aside set. Leftover `_old`
tables from a crashed run are pre-dropped inside the swap transaction, so a
crashed run never wedges subsequent ones.

The shared lifecycle lives in
`include/custom_functions/election_api_utils.py`; each table below is a
declarative `MartSync` entry (spec, mart, gate, FK parents) consumed by a
single task-group factory. The only cross-group ordering is
`parent.build_indexes_and_fk >> child.build_indexes_and_fk`: a staging FK
needs the referenced staging table loaded with its PK in place. Loads run in
parallel.

Every run publishes: the swap runs as soon as every table's quality gate has
passed, and a failed gate stops it. There is no rehearsal switch. The old
`election_api_swap_enabled` Variable was the cutover switch from the legacy
writers, and a forgotten Variable silently stopped a run publishing while it
still reported success.

### The voter-density tables are here, not in a DAG of their own

`District_Voter_Density` (~59.3M rows) and its `_Meta` sibling are the two
largest tables in the set, and their marts rebuild `monthly` in dbt while this
DAG runs nightly — so most nights re-copy identical rows. They are still here
rather than on their own monthly schedule because that is the only way their
foreign key to `District` can exist at all: an FK from outside this set does
not survive the swap. `District` is renamed to `District_old`, which leaves any
outside FK pointing at the stale vintage, and `drop_old` then removes the
constraint with only a NOTICE — rows intact, constraint gone, orphans
insertable. Inside the set the FK references the staging sibling and rides the
renames with it, so it is enforced continuously.

The cost is a nightly full re-copy of data that only changes monthly. Measured
on dev 2026-09-04, first green run: the two tables add **59 minutes**, of which
`District_Voter_Density`'s load is 53 (59.3M rows at ~18.5k rows/s) and its
index and FK build is 3.5. For scale, the next-largest table in the set,
`DistrictTopIssue`, loads in under 8. The whole run went 19:56 to 20:57.

That rate was measured through the bastion tunnel, roughly a sixth of what the
same insert does against a local Postgres; the in-VPC connection has no
tunnel, so re-measure before relying on it. The read side is fast as long as `pyarrow` is installed
(`requirements.txt`), without which the connector drops to ~15k rows/s and the
read alone would take an hour.

Also ~20 GB transient once the `_old` vintage is counted alongside the live and
staging ones, with comparable WAL. The load commits once at the end, so that is
a single ~53-minute transaction holding back autovacuum database-wide. `ForeignKey(on_missing_parent="skip")` on both
is what keeps that safe: their marts lag District's, so a district an L2 rename
dropped is a stale row and is pruned, not a failure that would take the whole
set down.

This is the only copy of these two marts the app reads; the people-api
cluster that used to carry them is retired.

### Astro setup (Environment Manager):
- `aws_vpc_ecs` (Amazon Web Services) and the Variable `vpc_ecs_config`: what
  the operator needs to launch the steps. See `docs/vpc_ecs_task_operator.md`.
- `databricks_catalog` — Databricks catalog name (e.g., `goodparty_data_catalog`).
- `databricks_scopes` (optional) — OAuth scopes to request, comma-separated,
  matching those the service principal's secret was minted with (e.g.
  `sql, unity-catalog`). Unset requests `all-apis`, the SDK default. A secret
  minted without the scopes requested here is refused at the token endpoint.
- `election_api_source_schema` (optional) — Databricks schema holding the
  marts. Defaults to `dbt`, the canonical production-quality build, in both
  dev and prod (deliberately not `databricks_dbt_schema`, which points at
  `dbt_staging` for in-flight artifacts). Override on a dev deployment to
  test unmerged mart changes end to end from a development schema.

These three are passed to each step as `AIRFLOW_VAR_*` overrides.

### Credentials (not in Astro):
The election database and Databricks credentials are Secrets Manager secrets
(`data-platform-jobs/<env>/election-api-db` and `.../databricks`, each an
Airflow connection in JSON), which the task definition injects as
`AIRFLOW_CONN_ELECTION_API_DB` and `AIRFLOW_CONN_DATABRICKS`. The Astro
connections `election_api_db`, `databricks` / `databricks_dev` and
`gp_bastion_host` are no longer read by this DAG.

### Step size:
Each step's CPU and memory are the task definition's, set in
gp-terraform-dataplatform (`vpc_ecs_jobs.tf`). The `election-api-sync` worker
queue is no longer used: nothing heavy runs on an Astro worker.

### Resuming a run that was cut off:
The dev deployment hibernates at 01:00 UTC on weekdays and kills whatever is
running. To resume, clear the failed and unfinished tasks of the same run,
Downstream ticked:
- every step is safe to run again: a build drops and recreates its staging
  table; a load empties `<Table>_new` and refills it in one transaction, so a
  load that already committed is replaced rather than doubled; and
  `build_indexes_and_fk` counts the rows instead of rebuilding when an earlier
  attempt already committed its constraints;
- the swap checks every staging table has its primary key before it locks or
  renames anything, and names the ones that do not, so it cannot start
  half-ready;
- if a table's steps are stuck with no status, clear its `build_staging`
  (Downstream) so its whole chain runs again.

A fresh run rebuilds every staging table from scratch and is the simplest way
out of a tangled one.

### Deploy model:
Branch-to-deployment mapping lives in Astro's Git Deploys settings; see
`airflow/astro/README.md`.

The election-api Postgres schema is owned by the election-api repo. Prisma
migrations apply when election-api is deployed to the corresponding env, not
on PR merge alone. Check `_prisma_migrations` on the target Postgres before
kicking a sync that depends on new columns.
"""

import itertools

from airflow.sdk import dag, task_group
from include.custom_functions.election_api_steps import FINGERPRINT_ENV, code_fingerprint
from include.custom_functions.election_api_tables import TABLES, MartSync
from include.operators.vpc_ecs import VpcEcsTaskOperator
from pendulum import datetime as pendulum_datetime
from pendulum import duration

# Per-run settings the steps read as Airflow Variables. Templated from this
# deployment's Variables, so Astro stays the place to change them; the
# credentials come from the task definition, not from here.
RUN_ENV = {
    # Every step refuses to run unless the image's copy of the sync code is
    # this DAG's; see election_api_steps.
    FINGERPRINT_ENV: code_fingerprint(),
    "AIRFLOW_VAR_DATABRICKS_CATALOG": "{{ var.value.databricks_catalog }}",
    "AIRFLOW_VAR_ELECTION_API_SOURCE_SCHEMA": "{{ var.value.get('election_api_source_schema', 'dbt') }}",
    "AIRFLOW_VAR_DATABRICKS_SCOPES": "{{ var.value.get('databricks_scopes', '') }}",
    # A one-time id-overlap pass for the run it names; see election_api_steps.
    "AIRFLOW_VAR_ELECTION_API_SKIP_ID_OVERLAP": "{{ var.value.get('election_api_skip_id_overlap', '') }}",
    "ELECTION_API_RUN_ID": "{{ run_id }}",
}


def _xcom(task_id: str) -> str:
    return f"{{{{ ti.xcom_pull(task_ids='{task_id}') }}}}"


def _step(task_id: str, command: list[str]) -> VpcEcsTaskOperator:
    return VpcEcsTaskOperator(
        task_id=task_id,
        command=command,
        environment=RUN_ENV,
    )


# ---------------------------------------------------------------------------
# Task-group factory
# ---------------------------------------------------------------------------


def _build_group(table: MartSync) -> dict:
    """One build->load->index->gate task group for a table's staging copy.

    Each step is one Fargate task running the matching
    `election_api_steps` command. A step's count is the last line of its log,
    pushed as XCom and passed to the next step as `--count`.

    Returns handles to the tasks that participate in cross-group wiring.
    """
    gid = table.group_id
    handles: dict = {}

    @task_group(group_id=gid)
    def group():
        s = _step("build_staging", ["build-staging", "--table", gid])
        loaded = _step("load_staging", ["load-staging", "--table", gid])
        # The rows left after any pruning FK, which is what the gate must
        # weigh, not the load's own count taken before it.
        idx = _step(
            "build_indexes_and_fk",
            ["build-indexes-and-fk", "--table", gid, "--count", _xcom(f"{gid}.load_staging")],
        )
        qc = _step(
            "quality_checks",
            ["quality-checks", "--table", gid, "--count", _xcom(f"{gid}.build_indexes_and_fk")],
        )
        s >> loaded >> idx >> qc
        handles["build_staging"] = s
        handles["build_indexes_and_fk"] = idx
        handles["quality_checks"] = qc

    group()
    return handles


@dag(
    start_date=pendulum_datetime(2026, 5, 5, tz="UTC"),
    # 22:00 UTC, not midnight: the dev deployment hibernates at 01:00 and a
    # run that is still going gets its worker cordoned and its task killed.
    # The run needs about an hour, so this leaves three.
    schedule="0 22 * * *",
    max_consecutive_failed_dag_runs=5,
    max_active_runs=1,
    doc_md=__doc__,
    catchup=False,
    default_args={
        "owner": "Data Engineering Team",
        # Two attempts: a step that fails twice is not a transient blip.
        "retries": 1,
        "retry_delay": duration(seconds=30),
    },
    tags=["election_api", "postgres"],
    is_paused_upon_creation=True,
)
def sync_election_api():
    handles = {table.group_id: _build_group(table) for table in TABLES}
    # The staging builds run one after another. Each drops its old staging
    # table CASCADE, which also locks the sibling staging tables holding FKs
    # to it, and two such drops in parallel deadlock. A build takes seconds,
    # so the chain costs a minute or two; each load waits only for its own
    # build, so the loads still run in parallel.
    for before, after in itertools.pairwise(TABLES):
        handles[before.group_id]["build_staging"] >> handles[after.group_id]["build_staging"]
    for table in TABLES:
        # Self-references need no edge: the PK lands in the same transaction,
        # before the FK.
        for parent in table.parents:
            handles[parent]["build_indexes_and_fk"] >> handles[table.group_id]["build_indexes_and_fk"]

    swap = _step("swap", ["swap"])
    for table in TABLES:
        handles[table.group_id]["quality_checks"] >> swap
    swap >> _step("drop_old", ["drop-old"])


sync_election_api()
