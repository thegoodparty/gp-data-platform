"""Extract the five Anthropic Enterprise Analytics feeds into `raw.anthropic`.

Manual-only for bootstrap: `schedule=None`, `catchup=False`, one active run. The DAG stays paused
until the secret, connection and Variables are configured, then it is unpaused while it still
has no schedule so manual triggers execute. The later daily schedule is a separate release.

A manual trigger requires explicit closed UTC bounds `[start_date, end_date)` for all five feeds.
A completion marker is written only after every feed and page is validated and landed; a dry run
follows the same fetch and validation path but opens no Databricks connection and writes nothing.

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


def _utc_date(value) -> date:
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=UTC)
        return value.astimezone(UTC).date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC).date()
    raise ValueError(f"cannot read a UTC date from {value!r}")


def resolve_windows(context) -> dict[str, tuple[date, date]]:
    """Manual bounds are explicit closed UTC dates; a scheduled run uses data_interval_end."""
    params = context.get("params") or {}
    run_type = getattr(context.get("dag_run"), "run_type", "manual")
    today = datetime.now(UTC).date()

    if run_type == "scheduled":
        interval_end = context.get("data_interval_end")
        if interval_end is None:
            raise ValueError("a scheduled run needs data_interval_end")
        end_exclusive = _utc_date(interval_end)
        return analytics_windows(end_exclusive)

    start_text = params.get("start_date") or ""
    end_text = params.get("end_date") or ""
    start, end = parse_manual_bounds(start_text, end_text, today=today)
    return analytics_windows(end, backfill_start=start)


@dag(
    dag_id="extract_anthropic_analytics",
    start_date=pendulum_datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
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

        session = make_session(Variable.get(API_KEY_VARIABLE))
        try:
            result = load_analytics_windows(
                session,
                connection,
                landing,
                attempt_id,
                windows_by_feed,
                dry_run=dry_run,
            )
            return result
        finally:
            session.close()
            if connection is not None:
                connection.close()

    extract()


extract_anthropic_analytics()
