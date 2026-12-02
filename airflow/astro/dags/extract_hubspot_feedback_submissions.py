"""## Extract the HubSpot feedback survey submissions

Reads HubSpot's Feedback submissions object (CRM object type `0-19`) and lands one complete snapshot
per run in `raw.hubspot.companion_feedback_submissions`, with a completion marker in
`companion_feedback_submissions_runs` written last. dbt builds the PMF survey and Win satisfaction marts
from it, through the `hubspot_companion` source.

One task, because the landing is one snapshot and a task boundary would only add a partial state:
`extract` sweeps the object, inserts every submission, and writes the run's completion marker last.

### A full sweep, every run

Every run lists every submission. That is deliberate:

- the object is small (754 submissions in the frozen history, a few more a day), so a full read is
  about 8 list pages;
- a full read sees a submission removed in HubSpot, which a cursor never does;
- a full read re-reads a response whose free text changed without moving `hs_lastmodifieddate`.

`hs_lastmodifieddate` is landed anyway, so an incremental read is available if the volume grows.

### A partial run cannot shrink the live set

Rows are append-only under one run id, and the completion marker is written after the last record. The
staging model reads only the newest run that has a marker, so a run that dies halfway leaves the
previous complete snapshot in force. A marker rather than one atomic statement, because the landing
spans a page loop.

A sweep that returns nothing fails the run instead of writing a marker: an empty read is the shape a
broken token or a missing OAuth scope takes, and a marker over it would publish an empty live set.

### Connections and Variables (set in Astro Environment Manager)

- `databricks_hubspot_loader` (Airflow connection) — the loader's own Databricks identity,
  `sp_hubspot_loader`, which reaches `raw.hubspot` and nothing else. It is named by a Variable and is
  **required**: the DAG never falls back to the shared `databricks_conn_id`, because that resolves to
  the `airflow` service principal.
- `hubspot_companion_databricks_conn_id` — the Variable naming that connection. astro-prod only.
- `hubspot_companion_landing_schema` — `catalog.schema` the landing tables go in, `raw.hubspot` in
  production. One Variable rather than a catalog and a schema pair, so an environment cannot be
  half-pointed at production.
- `hubspot_companion_loader_token` — the read-only loader key. Read at task runtime and nowhere else.
  It needs the `crm.objects.feedback_submissions.read` scope; without it the sweep fails rather than
  landing nothing, which is the point of failing on an empty read.

### Schedule

Twice daily at 11:45 and 23:45 UTC, the same slot as Office Holders: after the Lakeflow pipeline's
11:00 and 23:00 runs and after the activity-association DAG at 11:30 and 23:30, so the companion tables
are current before the 12:02 and 00:02 dbt builds. The cadence lives here rather than in a deployment's
environment: it is a decision, and a schedule set per deployment is a silent surprise.

The DAG deploys `is_paused_upon_creation=True`: unpausing is the owner-gated activation step, and the
first run is what creates the landing tables.
"""

import logging

from airflow.sdk import Param, Variable, dag, get_current_context, task
from include.custom_functions.databricks_utils import connect_from_conn_id
from include.custom_functions.hubspot_feedback_submissions import (
    FeedbackExtractionConfig,
    extract_feedback_submissions,
)

# `make_session`, `attempt_run_id` and `split_landing_schema` are shared plumbing the office-holder
# loader already owns. Re-exporting them from the feedback module would make two names for one thing.
from include.custom_functions.hubspot_office_holders import (
    attempt_run_id,
    make_session,
    split_landing_schema,
)
from pendulum import datetime, duration

t_log = logging.getLogger("airflow.task")

TOKEN_VARIABLE = "hubspot_companion_loader_token"
# The loader's own Databricks connection, named by a Variable and required. No fallback to the shared
# `databricks_conn_id`: that resolves to the `airflow` service principal, and a loader asked to write
# raw as it would be given a grant nobody intended.
CONNECTION_VARIABLE = "hubspot_companion_databricks_conn_id"
# The loader's own location Variable, mirroring `hubspot_companion_landing_schema` in dbt. Pointing
# this at the catalog the other DAGs land dbt-readable copies in would put the rows where the dbt
# source never looks.
LANDING_SCHEMA_VARIABLE = "hubspot_companion_landing_schema"

# The same slot as the Office Holders loader: after the activity DAG, before the 12:02 and 00:02 builds.
SCHEDULE = "45 11,23 * * *"


@dag(
    dag_id="extract_hubspot_feedback_submissions",
    start_date=datetime(2026, 12, 1, tz="UTC"),
    schedule=SCHEDULE,
    catchup=False,
    # One writer per landing table, and a concurrent run would double the read for no gain.
    max_active_runs=1,
    # A deploy must not start this before the loader's connection and Variables exist.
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
def extract_hubspot_feedback_submissions():
    @task
    def extract() -> dict:
        context = get_current_context()
        dry_run = bool(context["params"]["dry_run"])
        run_id = attempt_run_id(context)

        # A dry run opens no connection, so it needs no Databricks credential: it exists to show what
        # the sweep would land. A real run requires the loader's own connection Variable, and an unset
        # one raises here rather than falling back.
        connection = None if dry_run else connect_from_conn_id(CONNECTION_VARIABLE)

        session = make_session()
        try:
            catalog, schema = split_landing_schema(Variable.get(LANDING_SCHEMA_VARIABLE))
            return extract_feedback_submissions(
                connection,
                session,
                FeedbackExtractionConfig(
                    catalog=catalog,
                    schema=schema,
                    token=Variable.get(TOKEN_VARIABLE),
                    run_id=run_id,
                    dry_run=dry_run,
                ),
            )
        finally:
            session.close()
            if connection is not None:
                connection.close()

    extract()


extract_hubspot_feedback_submissions()
