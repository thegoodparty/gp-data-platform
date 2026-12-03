"""Extract the HubSpot feedback survey submissions into `raw.hubspot`.

A full sweep every run, marker last, and an empty read raises rather than marking. The schedule sits
with Office Holders, between the activity DAG and the 12:02/00:02 builds. Deploys paused; unpausing is
the owner-gated step and the first run creates the landing tables.

Variables: `hubspot_companion_loader_token`, `hubspot_companion_landing_schema`, and
`hubspot_companion_databricks_conn_id`, which is the loader's own connection and required.
"""

import logging

from airflow.sdk import Param, Variable, dag, get_current_context, task
from include.custom_functions.databricks_utils import connect_from_conn_id
from include.custom_functions.hubspot_feedback_submissions import (
    FeedbackExtractionConfig,
    extract_feedback_submissions,
)

# Shared plumbing the office-holder loader already owns.
from include.custom_functions.hubspot_office_holders import (
    attempt_run_id,
    make_session,
    split_landing_schema,
)
from pendulum import datetime, duration

t_log = logging.getLogger("airflow.task")

TOKEN_VARIABLE = "hubspot_companion_loader_token"
# Required, no fallback: the shared `databricks_conn_id` is the airflow principal, which must not
# write raw.
CONNECTION_VARIABLE = "hubspot_companion_databricks_conn_id"
# Mirrors the dbt var; pointing it elsewhere would land rows where the dbt source never looks.
LANDING_SCHEMA_VARIABLE = "hubspot_companion_landing_schema"

# After the activity DAG, before the 12:02 and 00:02 builds.
SCHEDULE = "45 11,23 * * *"


@dag(
    dag_id="extract_hubspot_feedback_submissions",
    start_date=datetime(2026, 12, 1, tz="UTC"),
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
def extract_hubspot_feedback_submissions():
    @task
    def extract() -> dict:
        context = get_current_context()
        dry_run = bool(context["params"]["dry_run"])
        run_id = attempt_run_id(context)

        # A dry run needs no Databricks credential.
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
