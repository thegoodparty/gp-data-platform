"""## Extract the HubSpot Office Holder custom object

Reads the Office Holder custom object (object type `2-65502604`) through the HubSpot CRM API
and lands one complete snapshot per record in `raw.hubspot.companion_office_holders`, with
each record's linked Contact and Company ids. dbt reads it through the `hubspot_companion`
source.

One task, because the landing is one snapshot and a task boundary would only add a partial
state: `extract` sweeps the object, inserts every record, and writes the run's completion
marker last.

### A full sweep, every run

Every run lists every record and reads every record's links. That is deliberate and it is
the one place this differs from an incremental extractor:

- The app upserts a record and then creates its links in separate association calls, so a
  run landing between the two records empty arrays, and a later link change does not move
  the record's `hs_lastmodifieddate`, so a modified-since cursor would never revisit it.
- The model is one row per live record, and a cursor never sees a deletion.

The list endpoint is used rather than search, which stops at 10,000 results.

### A partial run cannot shrink the live set

Rows are append-only under one run id, and the completion marker row in
`companion_office_holders_runs` is written after the last record row. Staging reads only
the newest run that has a marker, so a run that dies halfway leaves the previous complete
snapshot in force. A marker rather than one atomic statement, because the landing spans a
page loop plus one association batch series per direction.

### Connections (set in Astro Environment Manager)

- `databricks_hubspot_loader` (Airflow connection) — the loader's own Databricks identity,
  `sp_hubspot_loader`, which reaches `raw.hubspot` and nothing else. It is named by a
  Variable and is **required**: the DAG never falls back to the shared `databricks_conn_id`,
  because that resolves to the `airflow` service principal, which runs every other DAG and
  must not be given a raw writer role.

### Variables

- `hubspot_companion_databricks_conn_id` — the Variable naming the loader's Databricks
  connection. **Set it in astro-prod only**: there is no dev loader principal yet, so an
  unset Variable fails the run here rather than letting it borrow the shared connection.
- `hubspot_companion_landing_schema` — `catalog.schema` the companion tables land in.
  Production is `raw.hubspot`. One Variable rather than a catalog and a schema pair, so an
  environment cannot be half-pointed at production, and so it matches the sibling DAG.
- `hubspot_companion_loader_token` — the read-only loader key. Read at task runtime and
  nowhere else.

### Params

- `dry_run` — sweep the object and log the counts, write nothing.

The DAG deploys `is_paused_upon_creation=True`: unpausing is the owner-gated activation step.

Unpause only AFTER the loader's Databricks connection and Variables exist. The first run
creates its landing tables, and only creates the schema when it is absent, so a schema this
principal makes would be one it owns.

### Schedule

Twice daily at 11:45 and 23:45 UTC, after the Lakeflow pipeline's 11:00 and 23:00 runs and
after the activity-association DAG at 11:30 and 23:30, so both companion tables are current
before the 12:02 and 00:02 dbt builds. The cadence lives here rather than in a deployment's
environment: it is a decision, and a schedule set per deployment is a silent surprise.
"""

import logging

from airflow.sdk import Param, Variable, dag, get_current_context, task
from include.custom_functions.databricks_utils import connect_from_conn_id
from include.custom_functions.hubspot_office_holders import (
    attempt_run_id,
    extract_office_holders,
    make_session,
    split_landing_schema,
)
from pendulum import datetime, duration

t_log = logging.getLogger("airflow.task")

TOKEN_VARIABLE = "hubspot_companion_loader_token"
# The loader's own Databricks connection, named by a Variable and required. There is no
# fallback to the shared `databricks_conn_id`: that resolves to the `airflow` service
# principal, which runs every other DAG, and a loader asked to write raw as it would be
# given a grant nobody intended.
CONNECTION_VARIABLE = "hubspot_companion_databricks_conn_id"
# The loader's own location Variable, not the shared `databricks_catalog` one. The landing is
# in `raw`, whose tables a Lakeflow full refresh also writes, so pointing this at the catalog
# the other DAGs land dbt-readable copies in would put the rows somewhere the dbt source never
# looks. It mirrors the `hubspot_companion_landing_schema` dbt var, in `catalog.schema` form.
LANDING_SCHEMA_VARIABLE = "hubspot_companion_landing_schema"

# After the activity DAG, and before the 12:02 and 00:02 builds.
SCHEDULE = "45 11,23 * * *"


@dag(
    dag_id="extract_hubspot_office_holders",
    start_date=datetime(2026, 11, 1, tz="UTC"),
    schedule=SCHEDULE,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    doc_md=__doc__,
    default_args={
        "owner": "data-engineering",
        "retries": 3,
        "retry_delay": duration(seconds=60),
        "retry_exponential_backoff": True,
        "max_retry_delay": duration(minutes=10),
    },
    tags=["hubspot", "ingestion", "companion"],
    params={
        "dry_run": Param(
            False,
            type="boolean",
            description="Sweep the object and log the counts; write nothing.",
        ),
    },
)
def extract_hubspot_office_holders():
    @task
    def extract() -> dict:
        context = get_current_context()
        dry_run = bool(context["params"]["dry_run"])
        run_id = attempt_run_id(context)

        # A dry run opens no connection, so it needs no Databricks credential: it exists to
        # show what the sweep would land. A real run requires the loader's own connection
        # Variable, and an unset one raises here rather than falling back.
        connection = None if dry_run else connect_from_conn_id(CONNECTION_VARIABLE)

        session = make_session()
        try:
            catalog, schema = split_landing_schema(Variable.get(LANDING_SCHEMA_VARIABLE))
            return extract_office_holders(
                connection,
                session,
                Variable.get(TOKEN_VARIABLE),
                catalog,
                schema,
                run_id,
                dry_run=dry_run,
            )
        finally:
            session.close()
            if connection is not None:
                connection.close()

    extract()


extract_hubspot_office_holders()
