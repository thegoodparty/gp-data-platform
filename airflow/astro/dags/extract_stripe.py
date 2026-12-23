"""Extract Stripe into `raw.stripe`.

A full re-list of every stream every run, one task per stream so a stream that fails retries alone.
Rows that changed since the last completed attempt land in append-only snapshot tables, and a
per-stream completion marker is written last. Runs as the loader's own Service Principal
`sp_stripe_loader`, never as the shared `airflow` principal.

Daily at 22:00 UTC, after the day's Stripe activity and before the 00:02 dbt build. The DAG
deploys paused. Identity, the connection, the Variables and the activation order are in
`astro/docs/stripe.md`.

Variables: `stripe_api_key`, `stripe_landing_schema`, and `stripe_databricks_conn_id`, which is
the loader's own connection and required.
"""

import logging

from airflow.sdk import Param, Variable, dag, get_current_context, task
from include.custom_functions.databricks_utils import connect_from_conn_id
from include.custom_functions.stripe_api import (
    STREAMS,
    StripeExtractionConfig,
    attempt_run_id,
    extract_stream,
    make_session,
    split_landing_schema,
)
from pendulum import datetime, duration

t_log = logging.getLogger("airflow.task")

API_KEY_VARIABLE = "stripe_api_key"
# Required, no fallback: the shared `databricks_conn_id` is the airflow principal, which must not
# write raw.
CONNECTION_VARIABLE = "stripe_databricks_conn_id"
# Mirrors the dbt var; pointing it elsewhere would land rows where the dbt source never looks.
LANDING_SCHEMA_VARIABLE = "stripe_landing_schema"


def should_land(stream_name: str, requested: list[str]) -> bool:
    """Whether this stream is in the run's `streams` param. An unknown name raises."""
    requested_set = set(requested or [])
    unknown = requested_set - set(STREAMS)
    if unknown:
        raise ValueError(f"Unknown streams in the `streams` param: {sorted(unknown)}")
    return not requested_set or stream_name in requested_set


@dag(
    dag_id="extract_stripe",
    start_date=datetime(2026, 12, 1, tz="UTC"),
    schedule="0 22 * * *",
    catchup=False,
    # One writer per landing table, so two runs cannot duplicate each other's snapshots.
    max_active_runs=1,
    max_consecutive_failed_dag_runs=5,
    is_paused_upon_creation=True,
    doc_md=__doc__,
    default_args={
        "owner": "data-engineering",
        "retries": 3,
        "retry_delay": duration(seconds=60),
        "retry_exponential_backoff": True,
        "max_retry_delay": duration(minutes=10),
    },
    tags=["stripe", "ingestion", "finance"],
    params={
        "streams": Param(
            [],
            type="array",
            description=f"Land only these streams ({', '.join(STREAMS)}); empty lands all.",
        ),
        "dry_run": Param(
            False,
            type="boolean",
            description="Re-list the requested streams and log the counts; write nothing.",
        ),
    },
)
def extract_stripe():
    for stream_name in STREAMS:

        @task(task_id=stream_name)
        def _extract(stream_name=stream_name) -> dict:
            context = get_current_context()
            params = context.get("params") or {}
            requested = params.get("streams") or []
            if not should_land(stream_name, requested):
                t_log.info("%s not requested; skipping", stream_name)
                return {"stream": stream_name, "skipped": True}

            dry_run = bool(params.get("dry_run"))
            run_id = attempt_run_id(context)

            # A dry run needs no Databricks credential.
            connection = None if dry_run else connect_from_conn_id(CONNECTION_VARIABLE)

            session = make_session()
            try:
                catalog, schema = split_landing_schema(Variable.get(LANDING_SCHEMA_VARIABLE))
                return extract_stream(
                    connection,
                    session,
                    StripeExtractionConfig(
                        catalog=catalog,
                        schema=schema,
                        api_key=Variable.get(API_KEY_VARIABLE),
                        run_id=run_id,
                        dry_run=dry_run,
                    ),
                    stream_name,
                )
            finally:
                session.close()
                if connection is not None:
                    connection.close()

        _extract()


extract_stripe()
