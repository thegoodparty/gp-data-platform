"""Extract the HubSpot Office Holder custom object into `raw.hubspot`.

A full sweep every run, marker last, so a run that dies partway leaves the previous snapshot in force.
One task: the landing is one snapshot, so a task boundary would only add a partial state.

Schedule `SCHEDULE`, twice daily after the Lakeflow pipeline and the activity DAG, before the dbt
builds. Deploys paused; unpausing is the owner-gated step.

Variables: `hubspot_companion_loader_token`, `hubspot_companion_landing_schema`, and
`hubspot_companion_databricks_conn_id`, the loader's own connection, which is required.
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
# looks. The dbt side reads the same location through its `hubspot_landing_schema` var, in
# `catalog.schema` form; the Variable keeps this name because the Airflow deploy owns it.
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
