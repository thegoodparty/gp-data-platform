"""## Load BallotReady's weekly S3 exports into `raw.ballotready`

One task per stream, so a stream that fails retries alone. Airflow only orchestrates: every
statement runs server-side in Databricks as `sp_ballotready_loader`, and `COPY INTO` reads S3
through the Unity Catalog storage credential, so no data and no S3 credential passes through here.

`COPY INTO` skips a file it has already loaded, so a re-run loads nothing and a retry after a
partial failure is safe. There is no listing task, no watermark and no anti-join.

The DAG deploys paused. Identity, the connection, the Variables and the activation order are in
`astro/docs/ballotready_s3.md`.
"""

import logging

from airflow.sdk import Param, Variable, dag, get_current_context, task
from include.custom_functions.ballotready_s3 import STREAMS, land_stream, qualified_name
from include.custom_functions.databricks_utils import connect_from_conn_id
from include.custom_functions.hubspot_api import split_qualified_name
from pendulum import datetime, duration

t_log = logging.getLogger("airflow.task")

LANDING_SCHEMA_VARIABLE = "ballotready_s3_landing_schema"
# Required, with no fallback to the shared `databricks_conn_id`: that resolves to the `airflow`
# principal, which must not hold a raw writer role.
CONNECTION_VARIABLE = "ballotready_s3_databricks_conn_id"

_STREAM_NAMES = tuple(stream.name for stream in STREAMS)


def should_land(stream_name: str, requested: list[str]) -> bool:
    """Whether this stream is in the run's `streams` param. An unknown name raises, because a typo
    in a manual trigger must not look like a green run that landed nothing."""
    requested_set = set(requested or [])
    unknown = requested_set - set(_STREAM_NAMES)
    if unknown:
        raise ValueError(f"Unknown streams in the `streams` param: {sorted(unknown)}")
    return not requested_set or stream_name in requested_set


@dag(
    dag_id="load_ballotready_s3",
    # Monday only: the export is weekly, so a daily schedule could only find nothing new.
    schedule="0 10 * * 1",
    start_date=datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    # One writer per landing table, so two runs cannot duplicate COPY INTO's work.
    max_active_runs=1,
    max_consecutive_failed_dag_runs=5,
    doc_md=__doc__,
    default_args={
        "owner": "data-engineering",
        # A retry is usually a warehouse still starting or a transient S3 read, so back off rather
        # than re-hit it with a flat short delay.
        "retries": 3,
        "retry_delay": duration(seconds=30),
        "retry_exponential_backoff": True,
        "max_retry_delay": duration(minutes=10),
    },
    tags=["ballotready", "ingestion"],
    # Unpausing is the activation step, and it comes last, after the secret and Variables exist.
    is_paused_upon_creation=True,
    params={
        "streams": Param(
            [],
            type="array",
            description=f"Land only these streams ({', '.join(_STREAM_NAMES)}); empty lands all.",
        ),
        "dry_run": Param(False, type="boolean", description="Log statements and run nothing."),
    },
)
def load_ballotready_s3():
    for stream in STREAMS:

        @task(task_id=stream.name)
        def _land(stream=stream) -> dict:
            params = get_current_context()["params"]
            requested = params.get("streams") or []
            if not should_land(stream.name, requested):
                t_log.info("%s not requested; skipping", stream.name)
                return {"stream": stream.name, "skipped": True}

            catalog, schema = split_qualified_name(
                Variable.get(LANDING_SCHEMA_VARIABLE), LANDING_SCHEMA_VARIABLE
            )
            t_log.info(
                "ballotready [%s]: landing into %s",
                stream.name,
                qualified_name(catalog, schema, stream),
            )

            # A dry run builds and logs every statement and touches nothing, so no connection.
            if params.get("dry_run"):
                loaded = land_stream(None, catalog, schema, stream, dry_run=True)
                return {"stream": stream.name, "rows_landed": loaded, "dry_run": True}

            connection = connect_from_conn_id(CONNECTION_VARIABLE)
            try:
                loaded = land_stream(connection, catalog, schema, stream)
            finally:
                connection.close()

            # Zero is the steady state, not a failure: COPY INTO skips files it already loaded.
            if loaded == 0:
                t_log.warning(
                    "ballotready [%s]: no rows landed. Expected on a re-run, but after a Monday "
                    "delivery check the PATTERN.",
                    stream.name,
                )
            return {"stream": stream.name, "rows_landed": loaded}

        _land()


load_ballotready_s3()
