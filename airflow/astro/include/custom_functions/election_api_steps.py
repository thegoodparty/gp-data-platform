"""Run one step of the election-api sync, for the in-VPC Fargate container.

The `sync_election_api` DAG launches one Fargate task per step, each running
this module with the step and table it owns:

    python -m include.custom_functions.election_api_steps load-staging --table district

The steps are the DAG's former task bodies, unchanged. Connections and
Variables are read through `airflow.sdk` as before; in the container they come
from `AIRFLOW_CONN_*` / `AIRFLOW_VAR_*` environment variables (the task
definition and the operator's overrides set them), so no Airflow server is
needed.

The step's result is its last line starting `RESULT `, which the operator
pushes as XCom: a row count for `load-staging` and `build-indexes-and-fk`, `ok`
for the rest. It is marked rather than simply printed last, because a library
can log after it: the Databricks connector does, at interpreter shutdown.
"""

import argparse
import json
import logging
import os
import sys
from collections.abc import Callable

from airflow.sdk import Variable
from include.custom_functions.election_api_tables import TABLES, TABLES_BY_GROUP, MartSync
from include.custom_functions.election_api_utils import (
    apply_constraints,
    assert_staging_ready_for_swap,
    bulk_insert_from_databricks,
    create_staging_table,
    drop_old_tables,
    run_quality_checks,
    staging_columns,
    swap_staging_into_target,
)
from include.custom_functions.postgres_utils import get_postgres_via_ssh
from include.vpc_jobs.image_tag import image_tag

PG_CONN_ID = "election_api_db"

# The DAG (deployed to Astro) and these steps (baked into the image) ship
# separately. The DAG asks for the image whose tag is the digest of its own
# `include/`, and passes that digest here too; a step refuses to run if its
# image holds anything else, so it never touches the database with gates or
# a table list the DAG doesn't show.
FINGERPRINT_ENV = "ELECTION_API_CODE_FINGERPRINT"

# The line the operator reads as this step's result (VpcEcsTaskOperator).
RESULT_PREFIX = "RESULT "

# A one-time pass on the id-overlap gate, for a live table that has to catch up
# across a known re-key: JSON {"run_id": "<dag run id>", "tables": ["<group>"]}.
# It applies only to the DAG run it names, so leaving it set cannot weaken the
# next run; the count and null gates still apply. RUN_ID_ENV is the run the
# DAG passes in.
OVERRIDE_VARIABLE = "election_api_skip_id_overlap"
RUN_ID_ENV = "ELECTION_API_RUN_ID"


def code_fingerprint() -> str:
    """The digest of the `include/` this code was loaded from."""
    return image_tag()


def _check_fingerprint() -> None:
    expected = os.environ.get(FINGERPRINT_ENV, "")
    actual = code_fingerprint()
    if expected != actual:
        raise SystemExit(
            f"This image's election sync code ({actual[:12]}) is not the DAG's "
            f"({expected[:12] or 'unset'}). The image and the DAG were built from different "
            "include/ trees; the image for the DAG's code may not be pushed yet."
        )


def open_pg():
    """A direct Postgres connection: inside the VPC there is no bastion."""
    return get_postgres_via_ssh(bastion_conn_id=None, pg_conn_id=PG_CONN_ID)


def _build_staging(table: MartSync, _count: int | None) -> str:
    with open_pg() as conn:
        create_staging_table(conn, table.spec)
    return "ok"


def _load_staging(table: MartSync, _count: int | None) -> str:
    catalog = Variable.get("databricks_catalog")
    schema = Variable.get("election_api_source_schema", default="dbt") or "dbt"
    with open_pg() as conn:
        # The live table's own columns drive the load: dbt must publish every
        # one of them, with matching names and types.
        columns = staging_columns(conn, table.spec)
        col_list = ", ".join(f"`{c}`" for c in columns)
        query = f"SELECT {col_list} FROM `{catalog}`.`{schema}`.`{table.source_model}`"
        loaded = bulk_insert_from_databricks(
            conn,
            table.spec,
            source_query=query,
            target_columns=columns,
            partition_column=table.partition_column,
        )
    return str(loaded)


def _build_indexes_and_fk(table: MartSync, count: int | None) -> str:
    """Prints the rows left after any pruning FK, which is what the gate must
    weigh, not the load's own count taken before it."""
    assert count is not None
    with open_pg() as conn:
        remaining = apply_constraints(conn, table.spec, count)
    return str(remaining)


def _overlap_override_applies(table: MartSync) -> bool:
    raw = Variable.get(OVERRIDE_VARIABLE, default="") or ""
    if not raw.strip():
        return False
    try:
        override = json.loads(raw)
        run_id, tables = override["run_id"], override["tables"]
    except (ValueError, KeyError, TypeError) as exc:
        raise SystemExit(f"{OVERRIDE_VARIABLE} must be JSON with run_id and tables: {exc}") from exc
    if not isinstance(run_id, str) or not run_id or not isinstance(tables, list):
        raise SystemExit(f"{OVERRIDE_VARIABLE} needs a non-empty run_id and a list of tables")
    unknown = sorted(set(tables) - set(TABLES_BY_GROUP))
    if unknown:
        raise SystemExit(f"{OVERRIDE_VARIABLE} names unknown tables: {', '.join(unknown)}")
    return run_id == os.environ.get(RUN_ID_ENV, "") and table.group_id in tables


def _quality_checks(table: MartSync, count: int | None) -> str:
    assert count is not None
    skip = _overlap_override_applies(table)
    with open_pg() as conn:
        run_quality_checks(conn, table.spec, table.gate, count, skip_id_overlap=skip)
        if table.extra_checks:
            table.extra_checks(conn, table.spec, count)
    return "ok"


def _swap() -> str:
    with open_pg() as conn:
        assert_staging_ready_for_swap(conn, [t.spec for t in TABLES])
        swap_staging_into_target(conn, [t.spec for t in TABLES])
    return "ok"


def _drop_old() -> str:
    with open_pg() as conn:
        drop_old_tables(conn, [t.spec for t in TABLES])
    return "ok"


# step -> (runner, needs --count)
TABLE_STEPS: dict[str, tuple[Callable[[MartSync, int | None], str], bool]] = {
    "build-staging": (_build_staging, False),
    "load-staging": (_load_staging, False),
    "build-indexes-and-fk": (_build_indexes_and_fk, True),
    "quality-checks": (_quality_checks, True),
}
SET_STEPS: dict[str, Callable[[], str]] = {
    "swap": _swap,
    "drop-old": _drop_old,
}


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="election_api_steps",
        description="Run one step of the election-api sync.",
    )
    parser.add_argument("step", choices=[*TABLE_STEPS, *SET_STEPS])
    parser.add_argument("--table", help="group_id of the table (table steps only)")
    # type=int, so a missing upstream XCom rendered as "None" fails here,
    # before any connection opens, rather than running on a made-up zero.
    parser.add_argument("--count", type=int, help="the upstream step's row count")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    _check_fingerprint()

    if args.step in SET_STEPS:
        result = SET_STEPS[args.step]()
    else:
        runner, needs_count = TABLE_STEPS[args.step]
        if not args.table:
            parser.error(f"{args.step} needs --table")
        if args.table not in TABLES_BY_GROUP:
            parser.error(f"unknown table {args.table!r}; known: {', '.join(sorted(TABLES_BY_GROUP))}")
        if needs_count and args.count is None:
            parser.error(f"{args.step} needs --count")
        result = runner(TABLES_BY_GROUP[args.table], args.count)

    # Marked, because a library can still log after this (the Databricks
    # connector does, at interpreter shutdown); the operator takes the last
    # RESULT line, not the last line.
    print(f"{RESULT_PREFIX}{result}", flush=True)
    return 0


def configure_logging() -> None:
    """Log to stdout, the stream the result is printed on.

    The awslogs driver reads stdout and stderr on separate pipes with no
    order between them, and the operator takes the newest line as the
    result, so a log line on stderr could land after it. On one stream, write
    order is read order. `force` replaces any handler already installed.
    """
    logging.basicConfig(
        stream=sys.stdout,
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        force=True,
    )


if __name__ == "__main__":
    configure_logging()
    sys.exit(main())
