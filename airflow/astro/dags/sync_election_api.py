"""
## Sync election-api marts from Databricks to PostgreSQL

Builds a complete staging copy of every election-api Postgres table from its
dbt mart in Databricks, then swaps the entire set into place in one atomic
transaction. Each table is one task group with the same build lifecycle:

1. **build_staging** — drop & recreate `staging."<Table>_new"` LIKE the live
   target (no indexes — fast bulk-insert).
2. **load_staging** — stream the source mart from Databricks into staging.
   Runs on the `election-api-sync` worker queue (see Worker queue below).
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

The swap is gated behind the `election_api_swap_enabled` Variable (rehearsal
mode unless it is exactly "true"): every night while disabled is a full
dress rehearsal — every staging table built, loaded, indexed, and gated;
only the swap is withheld. This DAG is the only writer to these tables, so
rehearsal freezes ALL of them: keep the rehearsal window short.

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

That rate is roughly a sixth of what the same insert does against a local
Postgres, so the ceiling here is the bastion tunnel and the worker, not
Databricks — the read side is fast as long as `pyarrow` is installed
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

### Connections (set in Astro Environment Manager):
- `databricks` / `databricks_dev` (Generic) — Databricks OAuth M2M.
- `gp_bastion_host` (SSH) — bastion for tunneling to PostgreSQL.
- `election_api_db` (Postgres) — election-api database credentials.

### Variables (set in Astro Environment Manager):
- `databricks_conn_id` — selects Databricks connection
  (e.g., `databricks_dev` in dev, `databricks` in prod).
- `databricks_catalog` — Databricks catalog name (e.g., `goodparty_data_catalog`).
- `election_api_bastion_conn_id` (optional) — SSH bastion to tunnel through.
  Defaults to `gp_bastion_host`. Set to an empty string for local dev on VPN
  where the Postgres host is reachable directly.
- `election_api_swap_enabled` — cutover switch for the set-wise swap.
  Anything but "true" is rehearsal mode (no table is swapped).
- `databricks_scopes` (optional) — OAuth scopes to request, comma-separated,
  matching those the service principal's secret was minted with (e.g.
  `sql, unity-catalog`). Unset requests `all-apis`, the SDK default. A secret
  minted without the scopes requested here is refused at the token endpoint.
- `election_api_source_schema` (optional) — Databricks schema holding the
  marts. Defaults to `dbt`, the canonical production-quality build, in both
  dev and prod (deliberately not `databricks_dbt_schema`, which points at
  `dbt_staging` for in-flight artifacts). Override on a dev deployment to
  test unmerged mart changes end to end from a development schema.

### Worker queue:
`load_staging` runs on the `election-api-sync` queue, declared per environment
in gp-terraform-dataplatform's `locals.tf`. Without it those tasks are never
picked up and fail with no logs. A load task peaks around 400 MB
(~250 MB of imports plus one `batch_size` fetch), so the queue is A5 at
concurrency 2 — five on one 2 GiB A5 is what OOM-killed these tasks. Keep the
concurrency low rather than widening it; Astro scales workers out from the
queued-task count, so low concurrency gives the DAG more cores, not fewer.

### Deploy model:
Branch-to-deployment mapping lives in Astro's Git Deploys settings; see
`airflow/astro/README.md`.

The election-api Postgres schema is owned by the election-api repo. Prisma
migrations apply when election-api is deployed to the corresponding env, not
on PR merge alone. Check `_prisma_migrations` on the target Postgres before
kicking a sync that depends on new columns.
"""

import logging

from airflow.sdk import Variable, dag, task, task_group
from include.custom_functions.election_api_tables import TABLES, MartSync
from include.custom_functions.election_api_utils import (
    apply_constraints,
    bulk_insert_from_databricks,
    create_staging_table,
    drop_old_tables,
    run_quality_checks,
    staging_columns,
    swap_staging_into_target,
)
from include.custom_functions.postgres_utils import get_postgres_via_ssh
from pendulum import datetime as pendulum_datetime
from pendulum import duration

t_log = logging.getLogger("airflow.task")

PG_CONN_ID = "election_api_db"
SWAP_GATE_VARIABLE = "election_api_swap_enabled"
# Loads run on their own worker queue at low concurrency; see the docstring.
LOAD_QUEUE = "election-api-sync"


def _open_pg():
    """Open a Postgres connection — tunneled in cloud, direct on VPN locally.

    The bastion connection id comes from the `election_api_bastion_conn_id`
    Airflow Variable; an empty value (or unset) bypasses the tunnel.
    """
    bastion = Variable.get("election_api_bastion_conn_id", default="gp_bastion_host")
    return get_postgres_via_ssh(
        bastion_conn_id=bastion or None,
        pg_conn_id=PG_CONN_ID,
    )


# ---------------------------------------------------------------------------
# Task-group factory
# ---------------------------------------------------------------------------


def _build_group(table: MartSync) -> dict:
    """One build->load->index->gate task group for a table's staging copy.

    Returns handles to the tasks that participate in cross-group wiring.
    """
    spec = table.spec
    handles: dict = {}

    @task_group(group_id=table.group_id)
    def group():
        @task
        def build_staging() -> None:
            with _open_pg() as conn:
                create_staging_table(conn, spec)

        @task(queue=LOAD_QUEUE)
        def load_staging() -> int:
            catalog = Variable.get("databricks_catalog")
            schema = Variable.get("election_api_source_schema", default="dbt")
            with _open_pg() as conn:
                # The live table's own columns drive the load: dbt must publish
                # every one of them, with matching names and types.
                columns = staging_columns(conn, spec)
                col_list = ", ".join(f"`{c}`" for c in columns)
                query = f"SELECT {col_list} " f"FROM `{catalog}`.`{schema}`.`{table.source_model}`"
                return bulk_insert_from_databricks(
                    conn,
                    spec,
                    source_query=query,
                    target_columns=columns,
                    partition_column=table.partition_column,
                )

        @task
        def build_indexes_and_fk(loaded_count: int) -> int:
            """Returns the rows left after any pruning FK, which is what the
            gate must weigh — not the load's own count, taken before it."""
            with _open_pg() as conn:
                return apply_constraints(conn, spec, loaded_count)

        @task
        def quality_checks(staged_count: int) -> None:
            with _open_pg() as conn:
                run_quality_checks(conn, spec, table.gate, staged_count)
                if table.extra_checks:
                    table.extra_checks(conn, spec, staged_count)

        s = build_staging()
        loaded = load_staging()
        idx = build_indexes_and_fk(loaded)
        qc = quality_checks(idx)
        s >> loaded >> idx >> qc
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
    # Self-references need no edge: the PK lands in the same transaction,
    # before the FK.
    for table in TABLES:
        for parent in table.parents:
            handles[parent]["build_indexes_and_fk"] >> handles[table.group_id]["build_indexes_and_fk"]

    @task.short_circuit
    def cutover_enabled() -> bool:
        enabled = Variable.get(SWAP_GATE_VARIABLE, default="false").strip().lower() == "true"
        if not enabled:
            t_log.info("Swap disabled (rehearsal mode); staging left for parity checks")
        return enabled

    @task
    def swap() -> None:
        with _open_pg() as conn:
            swap_staging_into_target(conn, [table.spec for table in TABLES])

    @task
    def drop_old() -> None:
        with _open_pg() as conn:
            drop_old_tables(conn, [table.spec for table in TABLES])

    gate = cutover_enabled()
    for table in TABLES:
        handles[table.group_id]["quality_checks"] >> gate
    gate >> swap() >> drop_old()


sync_election_api()
