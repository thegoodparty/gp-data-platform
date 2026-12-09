"""Run one step of the election-api sync, for the in-VPC Fargate container.

The `sync_election_api` DAG launches one Fargate task per step, each running
this module with the step and table it owns:

    python -m include.custom_functions.election_api_steps load-staging --table district

The steps are the DAG's former task bodies, unchanged. Connections and
Variables are read through `airflow.sdk` as before; in the container they come
from `AIRFLOW_CONN_*` / `AIRFLOW_VAR_*` environment variables (the task
definition and the operator's overrides set them), so no Airflow server is
needed.

The last line on stdout is the step's result, which the operator pushes as
XCom: a row count for `load-staging` and `build-indexes-and-fk`, `ok` for the
rest. Logs go to stdout too (`configure_logging`), because awslogs keeps no
order between stdout and stderr; on one stream, the result is last because it
is printed only after every connection has closed, the last thing that logs.
"""

import argparse
import hashlib
import logging
import os
import sys
from collections.abc import Callable
from pathlib import Path

from airflow.sdk import Variable
from include.custom_functions.election_api_tables import TABLES, TABLES_BY_GROUP, MartSync
from include.custom_functions.election_api_utils import (
    apply_constraints,
    bulk_insert_from_databricks,
    create_staging_table,
    drop_old_tables,
    run_quality_checks,
    staging_columns,
    swap_staging_into_target,
)
from include.custom_functions.postgres_utils import get_postgres_via_ssh

PG_CONN_ID = "election_api_db"

# The DAG (deployed to Astro) and these steps (baked into the pinned image)
# ship separately, and both read the table set. The DAG passes its fingerprint
# of the code below to every step, which refuses to run a different copy: a
# step whose gates, indexes or table list are not the ones the DAG shows must
# not touch the database.
FINGERPRINT_ENV = "ELECTION_API_CODE_FINGERPRINT"
FINGERPRINTED_FILES = (
    "election_api_steps.py",
    "election_api_tables.py",
    "election_api_utils.py",
    "postgres_utils.py",
    "databricks_utils.py",
)
_FINGERPRINT_DIR = Path(__file__).resolve().parent


def code_fingerprint() -> str:
    """sha256 over the files a step runs, in a fixed order."""
    digest = hashlib.sha256()
    for name in FINGERPRINTED_FILES:
        digest.update(name.encode())
        digest.update(b"\0")
        digest.update((_FINGERPRINT_DIR / name).read_bytes())
        digest.update(b"\0")
    return digest.hexdigest()


def _check_fingerprint() -> None:
    expected = os.environ.get(FINGERPRINT_ENV, "")
    actual = code_fingerprint()
    if expected != actual:
        raise SystemExit(
            f"This image's election sync code ({actual[:12]}) is not the DAG's "
            f"({expected[:12] or 'unset'}). Set vpc_ecs_image_tag to the image built "
            "from the commit Astro is running."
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


def _quality_checks(table: MartSync, count: int | None) -> str:
    assert count is not None
    with open_pg() as conn:
        run_quality_checks(conn, table.spec, table.gate, count)
        if table.extra_checks:
            table.extra_checks(conn, table.spec, count)
    return "ok"


def _swap() -> str:
    with open_pg() as conn:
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

    # Every connection has closed by now: this is the last line on stdout.
    print(result, flush=True)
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
