"""Tests for the BallotReady S3 -> `raw.ballotready` contract.

What is testable here is the contract, not the run: the projection against each table's DDL, the
CSV options that make the vendor's quoting parse, and the cutoff that keeps the one-time files out
of the weekly load. Nothing reaches S3 or the warehouse.

Header drift against the real exports is not testable from this repo: no export header is checked
in, and the staging models apply macros that make a parse of them unreliable. FAILFAST plus the
explicit projection catch drift at runtime, by column name.
"""

import sys
from unittest.mock import MagicMock

import pytest

# Stub the runtime modules so this collects in the airflow env, the dbt env or bare, matching
# test_bifrost_export.py. Direct assignment (not setdefault): the dbt env ships an incompatible
# airflow.sdk.
_STUBS = (
    "airflow",
    "airflow.sdk",
    "databricks",
    "databricks.sql",
    "databricks.sql.client",
    "databricks.sdk",
    "databricks.sdk.core",
)
for _mod in _STUBS:
    sys.modules[_mod] = MagicMock()

from include.custom_functions.ballotready_s3 import (  # noqa: E402
    CANDIDACIES,
    CUTOFF,
    METADATA_COLUMNS,
    OFFICE_HOLDERS,
    RECRUITMENT,
    STREAMS,
    build_copy,
    build_ddl,
    build_statements,
    land_stream,
    qualified_name,
)

_ONE_TIME = [s for stream in STREAMS for s in stream.statements if s.files]


def test_every_stream_projects_exactly_its_table_columns():
    """A column in the table but not the projection lands as nulls, and the reverse fails the COPY
    INTO. Comparing sets catches both, which a text test would not."""
    metadata = {name for name, _ in METADATA_COLUMNS}
    for stream in STREAMS:
        ddl = {name for name, _ in stream.ddl_columns}
        assert ddl == set(stream.weekly.vendor_columns) | metadata, stream.name
        assert len(ddl) == len(stream.ddl_columns), f"{stream.name} has a duplicate column"


@pytest.mark.parametrize("statement", _ONE_TIME, ids=lambda s: s.description)
def test_a_one_time_statement_nulls_only_real_columns(statement):
    """A typo here would project a column the table does not have, failing the load for the wrong
    reason. Each grouped statement's typed NULLs are its file's missing header columns."""
    assert set(statement.null_columns) <= set(statement.vendor_columns)


def test_the_office_holder_nulls_are_three_distinct_header_shapes():
    """The nine older files carry three header shapes, and a projection that just omitted a column
    would either land nulls silently or fail on the field count."""
    shapes = [set(s.null_columns) for s in OFFICE_HOLDERS.statements[1:]]
    assert shapes == [
        {"bio_text", "graphql_person_id", "image_url"},
        {"bio_text", "image_url"},
        set(),
    ]
    assert all(len(s.vendor_columns) == len(OFFICE_HOLDERS.vendor_columns) for s in OFFICE_HOLDERS.statements)


def test_statements_run_ddl_first_then_weekly_then_one_time():
    """The DDL must precede the first COPY INTO, and the weekly statement must precede the one-time
    ones so a bad older file cannot block the load that keeps the data current."""
    for stream in STREAMS:
        statements = build_statements("c", "s", stream)
        assert statements[0].startswith("CREATE TABLE IF NOT EXISTS"), stream.name
        assert all(s.startswith("COPY INTO") for s in statements[1:]), stream.name
        assert "modifiedAfter" in statements[1], stream.name
        assert not any("modifiedAfter" in s for s in statements[2:]), stream.name


@pytest.mark.parametrize("stream", STREAMS, ids=lambda s: s.name)
def test_the_csv_options_and_no_force_on_every_statement(stream):
    """The exports hold quoted newlines and doubled quotes, which COPY INTO's defaults split and
    mangle without reporting a corrupt file. `force` would re-load every file on every run, losing
    the idempotency a retry depends on."""
    for statement in stream.statements:
        sql = build_copy("c", "s", stream, statement)
        assert "'multiLine' = 'true'" in sql
        assert """'escape' = '"'""" in sql
        assert "'mode' = 'FAILFAST'" in sql
        assert "'header' = 'true'" in sql
        assert "'mergeschema' = 'true'" in sql.lower()
        assert "force" not in sql.lower()


def test_the_cutoff_is_only_on_the_weekly_statement():
    """A `modifiedAfter` on a one-time statement would exclude every file it names, making it a
    silent no-op that looks like success."""
    for stream in STREAMS:
        for statement in stream.statements[1:]:
            assert "modifiedAfter" not in build_copy("c", "s", stream, statement), stream.name


def test_the_ddl_creates_but_never_replaces():
    """CREATE OR REPLACE would drop the landed history on every run."""
    for stream in STREAMS:
        ddl = build_ddl("c", "s", stream).upper()
        assert ddl.startswith("CREATE TABLE IF NOT EXISTS")
        assert "REPLACE" not in ddl and "DROP" not in ddl


def test_identifiers_are_validated_before_interpolation():
    """Identifiers cannot be bound as parameters in DDL, so an injection attempt or a typo has to
    fail here rather than become SQL."""
    with pytest.raises(ValueError, match="not a valid SQL identifier"):
        qualified_name("raw", "bad schema", CANDIDACIES)
    with pytest.raises(ValueError, match="not a valid SQL identifier"):
        qualified_name("raw", "s; DROP TABLE x", CANDIDACIES)


def test_the_cutoff_is_the_freeze_instant():
    """A moving cutoff would silently skip a late delivery of an older vintage."""
    assert CUTOFF == "2026-11-16T10:16:56.000Z"


def _cursor(rows=None, description=None):
    cursor = MagicMock()
    cursor.fetchall.return_value = rows or []
    cursor.description = description
    connection = MagicMock()
    connection.cursor.return_value.__enter__.return_value = cursor
    return connection, cursor


def test_land_stream_sums_the_inserted_rows_by_name():
    """The result also carries a corrupt-file count, so reading by position would pick the wrong
    number."""
    connection, _ = _cursor(
        rows=[(5, 0), (7, 0)], description=[("num_inserted_rows",), ("num_skipped_corrupt_files",)]
    )
    assert land_stream(connection, "c", "s", RECRUITMENT) == 12


def test_an_unrecognised_result_shape_raises():
    """Reporting zero would turn a contract change into a green run that landed nothing."""
    connection, _ = _cursor(rows=[(1,)], description=[("something_else",)])
    with pytest.raises(ValueError, match="no inserted-row count"):
        land_stream(connection, "c", "s", RECRUITMENT)


def test_a_dry_run_executes_nothing():
    connection, cursor = _cursor()
    assert land_stream(connection, "c", "s", RECRUITMENT, dry_run=True) == 0
    cursor.execute.assert_not_called()
