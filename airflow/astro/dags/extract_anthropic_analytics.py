"""Extract the five Anthropic Enterprise Analytics feeds into `raw.anthropic`.

Runs daily at 20:00 UTC, three hours after the typical 17:00 UTC engagement publish. Scheduled
runs reread 30 closed UTC days for cost_report, usage_report and user_cost_report, and 3 closed
UTC days for users and summaries, using the UTC date of the run's `data_interval_end` as the
exclusive end. Manual triggers, including dry runs, require explicit closed `[start_date, end_date)`
bounds. For a gap longer than a feed's lookback, compare completed coverage with the closed-day
calendar and use a manual run. `catchup=False`, one active run, and a new DAG record is paused.

Variables: `anthropic_analytics_api_key`, `anthropic_landing_schema`, and
`anthropic_databricks_conn_id`, the loader's own connection, which is required.
"""

import logging
from datetime import UTC, date, datetime

from airflow.sdk import Param, Variable, dag, get_current_context, task
from include.custom_functions.anthropic_analytics import (
    analytics_windows,
    load_analytics_windows,
    make_session,
    parse_manual_bounds,
    scheduled_analytics_windows,
    split_landing_schema,
)
from include.custom_functions.databricks_utils import connect_from_conn_id
from pendulum import datetime as pendulum_datetime
from pendulum import duration

t_log = logging.getLogger("airflow.task")

API_KEY_VARIABLE = "anthropic_analytics_api_key"
LANDING_SCHEMA_VARIABLE = "anthropic_landing_schema"
CONNECTION_VARIABLE = "anthropic_databricks_conn_id"


def attempt_id_for(context) -> str:
    """One task attempt's id, `dag_run_id.try_number`, matching the HubSpot loader pattern."""
    dag_run_id = context["dag_run"].run_id
    try_number = getattr(context.get("ti") or context.get("task_instance"), "try_number", 1)
    return f"{dag_run_id}.{try_number}"


def resolve_windows(context) -> dict[str, tuple[date, date]]:
    """Scheduled runs use per-feed lookbacks before data_interval_end; manual runs need bounds."""
    dag_run = context["dag_run"]
    if dag_run.run_type == "scheduled":
        interval_end = context.get("data_interval_end")
        if interval_end is None:
            raise ValueError("a scheduled run requires data_interval_end")
        end = interval_end.astimezone(UTC)
        return scheduled_analytics_windows(date(end.year, end.month, end.day))
    params = context.get("params") or {}
    today = datetime.now(UTC).date()
    start_text = params.get("start_date") or ""
    end_text = params.get("end_date") or ""
    start, end = parse_manual_bounds(start_text, end_text, today=today)
    return analytics_windows(end, backfill_start=start)


@dag(
    dag_id="extract_anthropic_analytics",
    start_date=pendulum_datetime(2026, 1, 1, tz="UTC"),
    schedule="0 20 * * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    doc_md=__doc__,
    default_args={
        "owner": "data-engineering",
        "retries": 2,
        "retry_delay": duration(minutes=5),
        "retry_exponential_backoff": True,
        "max_retry_delay": duration(minutes=30),
    },
    tags=["anthropic", "ingestion", "finance"],
    params={
        "start_date": Param(
            "",
            type="string",
            description="Explicit closed UTC start date YYYY-MM-DD. Required for manual runs.",
        ),
        "end_date": Param(
            "",
            type="string",
            description="Explicit exclusive UTC end date YYYY-MM-DD. Required for manual runs.",
        ),
        "dry_run": Param(
            False,
            type="boolean",
            description="Fetch and validate all five feeds; open no Databricks connection and write nothing.",
        ),
    },
)
def extract_anthropic_analytics():
    @task
    def extract() -> dict:
        context = get_current_context()
        # Validate bounds before reading any Variable or opening anything, so a malformed
        # manual trigger fails without side effects.
        windows_by_feed = resolve_windows(context)
        dry_run = bool((context.get("params") or {}).get("dry_run"))
        attempt_id = attempt_id_for(context)

        landing_schema = Variable.get(LANDING_SCHEMA_VARIABLE)
        catalog, schema = split_landing_schema(landing_schema)
        landing = f"{catalog}.{schema}"

        # A dry run opens no connection, so it needs no Databricks credential.
        connection = None if dry_run else connect_from_conn_id(CONNECTION_VARIABLE)
        try:
            # Build the session inside the connection scope so a missing or blank key still
            # closes an opened warehouse connection.
            session = make_session(Variable.get(API_KEY_VARIABLE))
            try:
                return load_analytics_windows(
                    session,
                    connection,
                    landing,
                    attempt_id,
                    windows_by_feed,
                    dry_run=dry_run,
                )
            finally:
                session.close()
        finally:
            if connection is not None:
                connection.close()

    extract()


extract_anthropic_analytics()
