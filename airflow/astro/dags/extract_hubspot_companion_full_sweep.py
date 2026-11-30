"""## HubSpot companion loader: weekly full sweep

Triggers `extract_hubspot_companion` with `full_sweep=True`, so every activity's contact
links are re-read rather than only those whose `hs_lastmodifieddate` moved.

### Why this is its own DAG

`extract_hubspot_companion` is incremental on each activity's own `hs_lastmodifieddate`, and
adding or removing a contact link does not move that timestamp. An incremental run alone
would therefore keep a removed link forever, and never notice a link added to an old
activity. One pass over the worklist a week bounds that staleness.

A separate DAG rather than a conditional inside the main one, because the two have different
cadences and different failure meanings: a failed incremental run leaves yesterday's
associations in place, which is a day's staleness, while a failed full sweep only means the
bound has not tightened this week.

### Schedule

Sunday at **11:00 UTC**, after that morning's Lakeflow pipeline run at 11:00 and before the
12:02 dbt build, so the sweep lands in the same cycle as the incremental runs and dbt reads a
complete snapshot.
"""

from __future__ import annotations

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import dag
from pendulum import datetime, duration

DAG_ID = "extract_hubspot_companion_full_sweep"
TARGET_DAG_ID = "extract_hubspot_companion"

SCHEDULE = "0 11 * * 0"


@dag(
    dag_id=DAG_ID,
    schedule=SCHEDULE,
    start_date=datetime(2026, 11, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    # A deploy must not start this before the target DAG's connection and Variables exist,
    # for the same reason the companion DAGs deploy paused.
    is_paused_upon_creation=True,
    doc_md=__doc__,
    default_args={
        "owner": "data-engineering",
        "retries": 2,
        "retry_delay": duration(seconds=60),
    },
    tags=["hubspot", "companion", "ingestion"],
)
def extract_hubspot_companion_full_sweep():
    TriggerDagRunOperator(
        task_id="trigger_full_sweep",
        trigger_dag_id=TARGET_DAG_ID,
        conf={"full_sweep": True, "activities": []},
        # The target reads its trigger params from `conf`, so the run must carry them.
        wait_for_completion=False,
        reset_dag_run=False,
    )


extract_hubspot_companion_full_sweep()
