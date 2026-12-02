"""## Load BallotReady's weekly S3 exports into `raw.ballotready`

BallotReady delivers one full CSV export per stream to `s3://goodparty-ballotready` every Monday.
Airbyte ingested these until it was paused after its 2026-11-16 load; the frozen
`airbyte_source.ballotready_s3_*` tables stop at that week's file. This DAG lands the same files
in `raw.ballotready`, where the cutover swaps the staging models onto them and nothing downstream
changes.

| Task | Lands |
|---|---|
| `candidacies_v3` | `candidacies_v3`: candidates' races, positions, results |
| `office_holders_v3` | `office_holders_v3`: who holds each office |
| `recruitment_v1` | `recruitment_v1`: races, salary and filing requirements |

Three tasks, one per stream, so a stream that fails retries alone and the others still land.

### Airflow only orchestrates

Every statement runs server-side in Databricks as `sp_ballotready_loader`, through its own
connection. `COPY INTO` reads S3 through the Unity Catalog storage credential, so neither the data
nor an S3 credential passes through Airflow, and nothing here lists or reads the bucket. The only
secret is the SP's OAuth secret, which is the same arrangement the HubSpot companion loaders
already use.

### COPY INTO keeps the bookkeeping

`COPY INTO` skips a file it has already loaded, so a re-run loads nothing and a retry after a
partial failure is safe. There is no listing task, no watermark and no anti-join: the weekly
statement names a prefix and `modifiedAfter`, and the warehouse works out what is new.

### The tables are created here, not in Terraform

The loader creates its own landing tables, so it owns them and needs no grant on them afterwards.
That is how the Bifrost and HubSpot companion loaders work, and the schema, `CREATE TABLE` and
warehouse access come from the Terraform that already deployed (#114 in
`gp-terraform-dataplatform`). No column type or statement lives in Terraform.

### Ten older deliveries load once, then never again

Ten files between 2025-07 and 2026-11 are missing from Airbyte's tables. Each stream's one-time
statements catch up its own, and every one of them is a no-op after its first run. They run after
the weekly statement, so a bad older file can never block the Monday load.

### Connections (set in Astro Environment Manager):
- `databricks_ballotready_loader` (Connection) — the Starter warehouse's http path in `extra`,
  `login` the SP's client id, `password` its OAuth secret.

### Variables:
- `ballotready_s3_databricks_conn_id` — names the connection above. **Required, with no
  fallback:** the shared `databricks_conn_id` resolves to the `airflow` principal, which must not
  hold a raw writer role, so a missing Variable has to fail loudly.
- `ballotready_s3_landing_schema` — `raw.ballotready` in prod.

### Params:
- `dry_run` — build and log every statement, run nothing.
- `streams` — land only these streams; empty lands all three.

The DAG deploys `is_paused_upon_creation=True`. Unpausing is the activation step, and it comes
last, after the connection and Variables exist.
"""

import logging

from airflow.sdk import Param, Variable, dag, get_current_context, task
from include.custom_functions.ballotready_s3 import STREAMS, land_stream, qualified_name
from include.custom_functions.databricks_utils import connect_from_conn_id
from include.custom_functions.hubspot_api import split_qualified_name
from pendulum import datetime, duration

t_log = logging.getLogger("airflow.task")

LANDING_SCHEMA_VARIABLE = "ballotready_s3_landing_schema"
# The loader's own Databricks connection, named by a Variable and required. There is no fallback to
# the shared `databricks_conn_id`: that resolves to the `airflow` service principal, which runs
# every other DAG and must not hold a raw writer role.
CONNECTION_VARIABLE = "ballotready_s3_databricks_conn_id"

BUCKET = "s3://goodparty-ballotready"

_STREAM_NAMES = tuple(stream.name for stream in STREAMS)


def should_land(stream_name: str, requested: list[str]) -> bool:
    """Whether this stream is in the run's `streams` param.

    Raises on an unrecognised name rather than skipping everything, which is what a typo in a
    manual trigger would otherwise look like: a green run that landed nothing.
    """
    requested_set = set(requested or [])
    unknown_requested = requested_set - set(_STREAM_NAMES)
    if unknown_requested:
        raise ValueError(f"Unknown streams in the `streams` param: {sorted(unknown_requested)}")
    return not requested_set or stream_name in requested_set


@dag(
    dag_id="load_ballotready_s3",
    # Monday only: BallotReady delivers once a week, so a daily schedule would insert six runs a
    # week that can only log "nothing landed" and would bury a missed Monday delivery.
    schedule="0 10 * * 1",
    start_date=datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    # One writer per landing table, and a concurrent run would only duplicate COPY INTO's work.
    max_active_runs=1,
    max_consecutive_failed_dag_runs=5,
    doc_md=__doc__,
    default_args={
        "owner": "data-engineering",
        # Backoff rather than a flat delay: a retry here is usually a warehouse that is still
        # starting or a transient S3 read error, and a flat short delay tends to re-hit it.
        "retries": 3,
        "retry_delay": duration(seconds=30),
        "retry_exponential_backoff": True,
        "max_retry_delay": duration(minutes=10),
    },
    tags=["ballotready", "ingestion"],
    # Unpausing is the activation step. The DAG cannot run before Sanjay has minted the SP's OAuth
    # secret and created the connection and Variables in astro-prod.
    is_paused_upon_creation=True,
    params={
        "streams": Param(
            [],
            type="array",
            description=f"Land only these streams ({', '.join(_STREAM_NAMES)}); empty lands all.",
        ),
        "dry_run": Param(False, type="boolean", description="Log every statement and run nothing."),
    },
)
def load_ballotready_s3():
    for stream in STREAMS:

        @task(task_id=stream.name)
        def _land(stream=stream) -> dict:
            context = get_current_context()
            params = context["params"]

            requested = params.get("streams") or []
            if not should_land(stream.name, requested):
                t_log.info("%s not in requested streams %s; skipping", stream.name, sorted(set(requested)))
                return {"stream": stream.name, "skipped": True}

            catalog, schema = split_qualified_name(
                Variable.get(LANDING_SCHEMA_VARIABLE), LANDING_SCHEMA_VARIABLE
            )
            target = qualified_name(catalog, schema, stream)
            t_log.info("ballotready [%s]: landing into %s from %s", stream.name, target, BUCKET)

            # A dry run builds and logs every statement and touches nothing, so it does not open a
            # warehouse session at all.
            if params.get("dry_run"):
                loaded = land_stream(None, catalog, schema, stream, dry_run=True)
                return {"stream": stream.name, "rows_landed": loaded, "dry_run": True}

            connection = connect_from_conn_id(CONNECTION_VARIABLE)
            try:
                loaded = land_stream(connection, catalog, schema, stream)
            finally:
                connection.close()

            # Zero is the steady state, not an error: COPY INTO skips a file it has already loaded,
            # so a re-run, or a run before BallotReady has delivered, lands nothing.
            _warn_if_nothing_landed(loaded)
            return {"stream": stream.name, "rows_landed": loaded}

        _land()


def _warn_if_nothing_landed(loaded: int) -> None:
    if loaded == 0:
        t_log.warning(
            "ballotready: no rows landed. Expected on a re-run, but if this is the first run after "
            "a Monday delivery, check that BallotReady wrote under the stream's PATTERN."
        )


load_ballotready_s3()
