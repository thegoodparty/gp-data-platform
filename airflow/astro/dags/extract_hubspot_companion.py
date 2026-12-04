"""## HubSpot companion loader: activity-to-contact links, and contact-to-company links

Lands each HubSpot activity's linked contact ids into
`<landing schema>.companion_activity_contact_associations`, one complete snapshot per
activity, with an explicit empty array where it has none. Lands each live contact's linked
company ids into `<landing schema>.companion_contact_company_associations`, one complete
snapshot per contact, newest wins, with an explicit empty array where it has none.

This exists because Lakeflow Connect's activity tables carry no association of any kind.
The single-id fallbacks reach a few percent of rows and `int__user_hubspot_touches`
excludes unassociated activities, so without this table no activity type can cut over:
a Lakeflow-owned call with no association would leave the touch history while the staging
row count stayed flat.

### Configuration

Variables:
- `hubspot_companion_loader_token` — the dedicated loader key. Set by the owner, never
  committed, and read here at task runtime so it never reaches a rendered DAG field.
- `hubspot_companion_landing_schema` — `catalog.schema` the companion tables land in.
  `raw.hubspot` in production.
- `hubspot_companion_activity_source` — `catalog.schema` holding the activity tables the
  worklist reads, `raw.hubspot`. A Variable rather than a constant so the source can move
  without a code change.
- `hubspot_companion_databricks_conn_id` — the Variable naming the loader's own Databricks
  connection, `databricks_hubspot_loader`. **Required, with no fallback**: the shared
  `databricks_conn_id` resolves to the `airflow` service principal, which runs every other
  DAG and must not be given a raw writer role. See "Identity" below.

### Identity

The loader runs as `sp_hubspot_loader`, through the group `hubspot_ingestor`, which holds
`USE_CATALOG` on `raw` and `USE_SCHEMA` and `CREATE_TABLE` on `raw.hubspot`.

The Lakeflow pipeline runs as **the same principal**, so the activity tables it publishes
belong to the loader, and it reads them as their owner with no `SELECT` grant of its own. The
landing tables are created by the loader and therefore owned by it too. Anything that changes
who the pipeline runs as changes who owns those tables, so a rebuild is the operation to think
about, not a grant.

It is not a member of `ingestor`, so it reaches no other raw schema. The connection is set in
**astro-prod only**; there is no dev loader principal yet, so an unset Variable fails the run
rather than borrowing the shared connection.

### Params

`activities` narrows a manual run to a subset of the four types; it does not touch the
contacts task. `full_sweep` ignores the derived cursor and re-reads every activity, which
is what a backfill after a landing rebuild needs. `contacts` skips the contacts task, so a
manual activity-only run does not start it.

### The contacts task is independent of the four activity tasks

Anyone reading this DAG to decide what a slow run can delay needs the numbers, so they are
here rather than only in the PR.

- **No task depends on it and it depends on none.** The four activity tasks have no
  upstream and the dbt builds read their landing tables directly, so a contacts run that
  is slow or fails delays no activity task and no build.
- **`max_active_tasks` is five, one slot per task.** A cap of four would let a
  30-minute first contacts load hold the slot an activity task is waiting for, which is
  precisely the delay this task must not cause. The cap is this DAG's own concurrency, not
  the worker's, so raising it does not add a process to a host that is already at
  `worker_concurrency`.
- **`dagrun_timeout` is unset, deliberately.** What has to finish before 12:02 is each
  task's success, not the DAG run, so a DAG-level timeout would kill a healthy first
  contacts load to protect a deadline nothing here waits on. `max_active_runs=1` already
  keeps a second run from overlapping this one, and the two slots are 12 hours apart, so a
  three-hour task cannot delay the next run either.
- **`execution_timeout` on the contacts task is 3 hours.** The first load is about 25 to
  30 minutes for 333,000 contacts, anchored on the measured 2026-12-03 sweep (13:10 to
  14:09 for roughly 713,000 activities across four types, inserts included), and every
  later run is 10 to 12 minutes. Three hours is that first load with a wide margin, and it
  exists so a stuck paging loop fails the task rather than holding the run slot. The
  activity tasks keep their default; this is the only budget widened.
- **The one coupling left, stated rather than hidden:** `max_consecutive_failed_dag_runs`
  is 5, and it counts a failed contacts task like any other. Five consecutive DAG-wide
  failures would pause the DAG, which stops the activity tasks too. That takes 5 runs of 4
  attempts each, and a loader that broken should stop and be looked at rather than run
  quietly, so it is accepted rather than worked around.

### Cadence

Twice daily at **11:30 and 23:30 UTC**, after the Lakeflow pipeline's 11:00 and 23:00 runs
and before the 12:02 and 00:02 dbt builds, so dbt reads associations from the same cycle's
activity snapshot. Deploys paused; unpausing is the enable step.

**The weekly full sweep is a separate DAG.** The incremental cursor moves on an activity's
own `hs_lastmodifieddate`, which does not change when only an association is added or
removed, so an incremental run alone would keep a removed link forever.
`extract_hubspot_companion_full_sweep` triggers this DAG with `full_sweep=True` on Sundays at
14:00, which bounds that staleness and costs one pass over the worklist.

**The sweep runs after that day's 12:02 build, not before it.** This DAG runs one at a time,
so a sweep started at 11:00 would hold the only active-run slot and queue the 11:30
incremental, which is the run timed between the Lakeflow pipeline and the build. At 14:00 the
incremental is untouched, and the sweep's results reach dbt at the next 00:02 build.
"""

from __future__ import annotations

import logging
from datetime import UTC
from datetime import datetime as dt

from airflow.sdk import Param, Variable, dag, get_current_context, task
from include.custom_functions.databricks_utils import connect_from_conn_id
from include.custom_functions.hubspot_api import (
    ACTIVITY_OBJECTS,
    AssociationExtractionConfig,
    extract_activity_associations,
    split_qualified_name,
)
from include.custom_functions.hubspot_contact_company_links import (
    ContactCompanyLinksConfig,
    extract_contact_company_links,
)

# Shared plumbing the office-holder loader owns. Its attempt run id is the companion DAGs' one
# convention, so a retry here is scoped exactly as it is there.
from include.custom_functions.hubspot_office_holders import attempt_run_id
from pendulum import datetime, duration

t_log = logging.getLogger("airflow.task")

TOKEN_VARIABLE = "hubspot_companion_loader_token"
LANDING_SCHEMA_VARIABLE = "hubspot_companion_landing_schema"
ACTIVITY_SOURCE_VARIABLE = "hubspot_companion_activity_source"
# The loader's own Databricks connection, named by a Variable and required. There is no
# fallback to the shared `databricks_conn_id`: that resolves to the `airflow` service
# principal, which runs every other DAG.
CONNECTION_VARIABLE = "hubspot_companion_databricks_conn_id"

# Before the 12:02 and 00:02 builds, after the 11:00 and 23:00 pipeline runs.
SCHEDULE = "30 11,23 * * *"

# A first contacts load is about 25 to 30 minutes; a stuck paging loop should fail the task
# rather than hold the DAG's only active-run slot. See the module docstring for the reasoning.
CONTACTS_EXECUTION_TIMEOUT = duration(hours=3)

CONTACTS_TASK_ID = "extract_contact_company_links"

_ACTIVITY_NAMES = tuple(activity_object for activity_object, _ in ACTIVITY_OBJECTS)


def should_extract(activity_object: str, requested: list[str]) -> bool:
    """Whether this activity type is in the run's `activities` param.

    Raises on an unrecognised name rather than skipping everything, which is what a typo
    in a manual trigger would otherwise look like: a green run that read nothing.
    """
    requested_set = set(requested or [])
    unknown = requested_set - set(_ACTIVITY_NAMES)
    if unknown:
        raise ValueError(f"Unknown activities in the `activities` param: {sorted(unknown)}")
    return not requested_set or activity_object in requested_set


@dag(
    dag_id="extract_hubspot_companion",
    schedule=SCHEDULE,
    start_date=datetime(2026, 11, 20, tz="UTC"),
    catchup=False,
    # One writer per landing table, and a concurrent run would double the read load against
    # HubSpot for no gain.
    max_active_runs=1,
    # One slot per task, so no task ever queues another. The four activity tasks were the whole
    # DAG when this was the activity count; the contacts task is a fifth independent reader, and
    # leaving the cap at four would let a 30-minute first contacts load take the slot an activity
    # task is waiting for, which delays the 12:02 and 00:02 builds. The cap bounds this DAG's
    # concurrency, not the worker's: the worker's own `worker_concurrency` is the host bound.
    max_active_tasks=len(ACTIVITY_OBJECTS) + 1,
    max_consecutive_failed_dag_runs=5,
    doc_md=__doc__,
    # Backoff rather than a flat delay: a retry is usually a rate limit or a transient
    # network failure, and a flat short delay tends to re-hit whatever is still recovering.
    default_args={
        "retries": 3,
        "retry_delay": duration(seconds=30),
        "retry_exponential_backoff": True,
        "max_retry_delay": duration(minutes=10),
    },
    tags=["hubspot", "companion", "ingestion"],
    is_paused_upon_creation=True,
    params={
        "activities": Param(
            [],
            type="array",
            description=f"Read only these activity types ({', '.join(_ACTIVITY_NAMES)}); empty reads all.",
        ),
        "full_sweep": Param(
            False,
            type="boolean",
            description="Ignore the derived cursor and re-read every activity.",
        ),
        "contacts": Param(
            True,
            type="boolean",
            description="Also read every live contact's company links. Off skips only that task.",
        ),
    },
)
def extract_hubspot_companion():
    for activity_object, activity_type in ACTIVITY_OBJECTS:

        @task(task_id=f"extract_{activity_object}")
        def _extract(activity_object=activity_object, activity_type=activity_type) -> dict:
            context = get_current_context()
            params = context["params"]

            if not should_extract(activity_object, params["activities"]):
                t_log.info(
                    "%s not in requested activities %s; skipping",
                    activity_object,
                    sorted(set(params["activities"])),
                )
                return {"activity_type": activity_type, "skipped": True}

            catalog, schema = split_qualified_name(
                Variable.get(LANDING_SCHEMA_VARIABLE), LANDING_SCHEMA_VARIABLE
            )
            # .strip() on the token: a Variable pasted with a trailing newline is a
            # copy-paste error, not a value change.
            config = AssociationExtractionConfig(
                catalog=catalog,
                schema=schema,
                source_prefix=Variable.get(ACTIVITY_SOURCE_VARIABLE),
                api_token=Variable.get(TOKEN_VARIABLE).strip(),
                dag_run_id=context["dag_run"].run_id,
                extracted_at=dt.now(UTC).isoformat(),
                full_sweep=params["full_sweep"],
            )

            connection = connect_from_conn_id(CONNECTION_VARIABLE)
            try:
                return extract_activity_associations(connection, config, activity_object, activity_type)
            finally:
                connection.close()

        _extract()

    @task(task_id=CONTACTS_TASK_ID, execution_timeout=CONTACTS_EXECUTION_TIMEOUT)
    def _extract_contact_company_links() -> dict:
        context = get_current_context()
        if not context["params"]["contacts"]:
            t_log.info("contacts not requested; skipping the contact company links read")
            return {"skipped": True}

        catalog, schema = split_qualified_name(Variable.get(LANDING_SCHEMA_VARIABLE), LANDING_SCHEMA_VARIABLE)
        config = ContactCompanyLinksConfig(
            catalog=catalog,
            schema=schema,
            source_prefix=Variable.get(ACTIVITY_SOURCE_VARIABLE),
            api_token=Variable.get(TOKEN_VARIABLE).strip(),
            # Attempt-scoped, not the bare dag run id: a retry under the same run would otherwise
            # publish rows the failed attempt left, then write the marker that publishes them.
            run_id=attempt_run_id(context),
            extracted_at=dt.now(UTC).isoformat(),
        )

        connection = connect_from_conn_id(CONNECTION_VARIABLE)
        try:
            return extract_contact_company_links(connection, config)
        finally:
            connection.close()

    _extract_contact_company_links()


extract_hubspot_companion()
