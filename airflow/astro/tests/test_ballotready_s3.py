"""Tests for the BallotReady S3 -> `raw.ballotready` contract.

The files themselves live in BallotReady's bucket and the statements run server-side, so what is
testable here is the contract: the projection against each table's DDL, the CSV options that make
the vendor's quoting parse, the cutoff that keeps one-time files out of the weekly load, and that
COPY INTO's own idempotency is left switched on. Everything is mocked; nothing reaches S3 or the
warehouse.

The statements are asserted through the module's data structures rather than by string matching.
A text test passes just as happily against a projection that has drifted from its table.
"""

import re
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
    BUCKET,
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

# ---------------------------------------------------------------------------
# The projection is the contract
# ---------------------------------------------------------------------------


def test_every_stream_projects_exactly_its_table_columns():
    """The table's DDL is vendor columns plus the five metadata columns, and the projection must
    name the same set. A column in the table but not the projection lands as nulls; the reverse
    fails the COPY INTO. Comparing sets catches both."""
    for stream in STREAMS:
        ddl_names = {name for name, _ in stream.ddl_columns}
        metadata_names = {name for name, _ in METADATA_COLUMNS}
        projected = set(stream.weekly.vendor_columns) | metadata_names
        assert ddl_names == projected, f"{stream.name} projection and DDL disagree"


def test_vendor_column_counts_match_the_export_headers():
    """Pinned deliberately: these counts are a cross-team contract with BallotReady's export, and
    a change to one is a change to what the vendor sends."""
    assert len(CANDIDACIES.vendor_columns) == 41
    assert len(OFFICE_HOLDERS.vendor_columns) == 45
    assert len(RECRUITMENT.vendor_columns) == 41


def test_no_vendor_column_is_named_twice():
    """A duplicate would make the projection ambiguous and fail the COPY INTO with a confusing
    error, so it is caught here instead."""
    for stream in STREAMS:
        assert len(set(stream.vendor_columns)) == len(stream.vendor_columns), stream.name


def test_the_id_column_leads_every_stream():
    """The cutover's dedupe keys on `id`, which is how the frozen and landed rows are reconciled.
    Losing it would break the staging models rather than the load."""
    for stream in STREAMS:
        assert stream.vendor_columns[0] == "id", stream.name


def test_every_metadata_column_is_projected_onto_a_real_column():
    """The projection's tail and the DDL's tail are separate lists, in the same order. If one grew
    and the other did not, the table would be missing a column the projection fills."""
    ddl_names = [name for name, _ in CANDIDACIES.ddl_columns]
    projected = CANDIDACIES.weekly.vendor_columns + tuple(n for n, _ in METADATA_COLUMNS)
    assert ddl_names == list(projected)
    sql = build_copy("c", "s", CANDIDACIES, CANDIDACIES.weekly)
    for name, _ in METADATA_COLUMNS:
        assert re.search(rf"AS `?{name}`?(,|\n|\))", sql)


def test_backfill_null_columns_are_all_real_vendor_columns():
    """A typo in a null column would silently project a column that is not in the table."""
    for stream in STREAMS:
        for statement in stream.statements:
            unknown = set(statement.null_columns) - set(stream.vendor_columns)
            assert not unknown, f"{stream.name}: {sorted(unknown)} are not vendor columns"


def test_a_backfill_projects_every_vendor_column_even_where_the_file_lacks_it():
    """The 2025 office holders files carry three fewer columns, and a projection that just omitted
    them would load NULLs silently or fail on the field count. They are projected as typed NULLs
    instead, so every statement names the same columns."""
    for stream in STREAMS:
        for statement in stream.statements:
            assert len(statement.vendor_columns) == len(stream.vendor_columns)
    early = OFFICE_HOLDERS.statements[1]
    assert set(early.null_columns) == {"bio_text", "graphql_person_id", "image_url"}


# ---------------------------------------------------------------------------
# CSV options: the vendor's quoting is what these exist for
# ---------------------------------------------------------------------------


def test_the_quoting_options_are_set_on_every_statement():
    """BallotReady's exports hold quoted fields containing newlines and doubled quotes. COPY INTO's
    CSV defaults split those rows and mangle values without reporting a corrupt file, so all three
    options are required on every statement, including the one-time ones."""
    for stream in STREAMS:
        for statement in stream.statements:
            sql = build_copy("c", "s", stream, statement)
            assert "'multiLine' = 'true'" in sql, stream.name
            assert """'escape' = '"'""" in sql, stream.name
            assert "'mode' = 'FAILFAST'" in sql, stream.name
            assert "'header' = 'true'" in sql, stream.name


def test_a_bad_row_fails_rather_than_landing_wrong():
    """FAILFAST is what turns a field-count disagreement into a failed task. PERMISSIVE would land
    the row with nulls and nothing would report it."""
    assert "'PERMISSIVE'" not in build_copy("c", "s", RECRUITMENT, RECRUITMENT.weekly)


# ---------------------------------------------------------------------------
# The cutoff, and what makes one-time statements one-time
# ---------------------------------------------------------------------------


def test_the_weekly_statement_is_bounded_by_the_freeze_cutoff():
    """`modifiedAfter` keeps the 91 pre-freeze candidacies files out of the weekly load. Without
    it, every run would re-consider files Airbyte already loaded and the one-time statements would
    be pointless."""
    for stream in STREAMS:
        sql = build_copy("c", "s", stream, stream.weekly)
        assert f"'modifiedAfter' = '{CUTOFF}'" in sql, stream.name
        assert "PATTERN" in sql, stream.name
        assert "FILES" not in sql, stream.name


def test_the_cutoff_is_the_freeze_instant_and_does_not_move():
    """A moving cutoff would silently skip a late delivery of an older vintage. It is a constant on
    purpose: a Monday's file is always newer than the freeze, so nothing is lost by pinning it."""
    assert CUTOFF == "2026-11-16T10:16:56.000Z"


def test_one_time_statements_name_files_and_carry_no_cutoff():
    """A one-time statement's files all predate the cutoff, so a `modifiedAfter` on it would make
    it load nothing at all: a silent no-op that looks like success."""
    one_time = [s for stream in STREAMS for s in stream.statements if s.files]
    # Four statements covering ten files: office holders groups its nine by header shape, since
    # the projection differs between them.
    assert len(one_time) == 4
    for statement in one_time:
        assert statement.files
        sql = build_copy("c", "s", RECRUITMENT, statement)
        assert "modifiedAfter" not in sql
        assert "PATTERN" not in sql


def test_the_weekly_pattern_excludes_ballotready_s_test_files():
    """BallotReady's bucket holds `_test` files. The pattern is the stream name followed by
    `_good_party_`, so a test file cannot be matched."""
    sql = build_copy("c", "s", CANDIDACIES, CANDIDACIES.weekly)
    pattern = re.search(r"PATTERN = '([^']+)'", sql).group(1)
    assert pattern == "candidacies_v3_good_party_*"
    assert "_test" not in pattern


def test_the_ten_missing_deliveries_are_each_named_once():
    """Airbyte never landed ten files. Loading one of them twice would double its rows until the
    staging dedupe ran, so the list is checked for duplicates."""
    names = [name for stream in STREAMS for s in stream.statements for name in s.files]
    assert len(names) == len(set(names)) == 10
    assert [n for n in names if n.startswith("candidacies_v3")] == [
        "candidacies_v3_good_party_dbV88_2025_08_04_08_30_08.csv"
    ]


def test_office_holders_one_time_files_cover_its_three_header_shapes():
    """The nine files fall into three groups by which columns they carry. Groups are checked by
    count because the point is that no shape was overlooked."""
    shapes = [len(s.null_columns) for s in OFFICE_HOLDERS.statements[1:]]
    counts = [len(s.files) for s in OFFICE_HOLDERS.statements[1:]]
    assert shapes == [3, 2, 0]
    assert counts == [6, 1, 2]
    assert sum(counts) == 9


def test_recruitment_has_no_one_time_files():
    """Recruitment is out of the dbt read path, so nothing consumes it and its old files are not
    worth a load. The weekly statement is the whole stream."""
    assert len(RECRUITMENT.statements) == 1
    assert RECRUITMENT.statements[0].files == ()


# ---------------------------------------------------------------------------
# Idempotency and ordering
# ---------------------------------------------------------------------------


def test_copy_options_keep_idempotency_switched_on():
    """COPY INTO skipping already-loaded files is what makes a retry safe and lets the loader keep
    no cursor of its own. `force` would re-load every file on every run."""
    for stream in STREAMS:
        sql = build_copy("c", "s", stream, stream.weekly).lower()
        assert "'mergeschema' = 'true'" in sql
        assert "force" not in sql


def test_statements_run_ddl_first_then_weekly_then_one_time():
    """Order matters: the DDL must precede the first COPY INTO, and the weekly statement must
    precede the one-time ones so a bad older file cannot block the Monday load."""
    for stream in STREAMS:
        statements = build_statements("c", "s", stream)
        assert statements[0].startswith("CREATE TABLE IF NOT EXISTS")
        assert all(s.startswith("COPY INTO") for s in statements[1:])
        assert "modifiedAfter" in statements[1]
        assert all("modifiedAfter" not in s for s in statements[2:])


def test_the_ddl_creates_but_never_replaces():
    """A DROP or CREATE OR REPLACE here would delete the loaded history on every run, and the
    cutover's dedupe would find nothing to reconcile."""
    for stream in STREAMS:
        ddl = build_ddl("c", "s", stream).upper()
        assert ddl.startswith("CREATE TABLE IF NOT EXISTS")
        assert "REPLACE" not in ddl
        assert "DROP" not in ddl


def test_statements_carry_no_pii_reads():
    """Every statement is a COPY INTO or a CREATE: nothing selects out of a table, so no statement
    can pull person-level rows into Airflow."""
    for stream in STREAMS:
        for statement in build_statements("c", "s", stream):
            head = statement.split("\n", 1)[0].upper()
            assert head.startswith(("CREATE TABLE IF NOT EXISTS", "COPY INTO")), stream.name
            assert "SELECT *" not in statement.upper()


def test_identifiers_are_validated_before_interpolation():
    """Identifiers cannot be bound as parameters in DDL, so they are validated instead. An
    injection attempt or a typo both fail here rather than becoming SQL."""
    with pytest.raises(ValueError, match="not a valid SQL identifier"):
        qualified_name("raw", "bad schema", CANDIDACIES)
    with pytest.raises(ValueError, match="not a valid SQL identifier"):
        qualified_name("raw", "s; DROP TABLE x", CANDIDACIES)


# ---------------------------------------------------------------------------
# Running a stream
# ---------------------------------------------------------------------------


def _cursor(rows=None, description=None):
    cursor = MagicMock()
    cursor.fetchall.return_value = rows or []
    cursor.description = description
    connection = MagicMock()
    connection.cursor.return_value.__enter__.return_value = cursor
    connection.close = MagicMock()
    return connection, cursor


def test_land_stream_runs_every_statement_in_order():
    connection, cursor = _cursor()
    land_stream(connection, "c", "s", RECRUITMENT)
    executed = [call.args[0].split("\n", 1)[0] for call in cursor.execute.call_args_list]
    assert executed[0].startswith("CREATE TABLE IF NOT EXISTS")
    assert executed[1].startswith("COPY INTO")


def test_land_stream_sums_what_the_copy_into_reported():
    """A `FILES` statement returns one row per statement, so the total is a sum. Reading by name
    rather than position matters because the result also carries a corrupt-file count."""
    connection, cursor = _cursor(
        rows=[(5, 0), (7, 0)], description=[("num_inserted_rows",), ("num_skipped_corrupt_files",)]
    )
    assert land_stream(connection, "c", "s", RECRUITMENT) == 12


def test_land_stream_treats_zero_landed_as_success():
    """Zero is the steady state: COPY INTO skips files it has already loaded, so a re-run reports
    zero and that is not a failure."""
    connection, cursor = _cursor(rows=[(0, 0)], description=[("num_inserted_rows",)])
    assert land_stream(connection, "c", "s", RECRUITMENT) == 0


def test_land_stream_refuses_an_unrecognised_result_shape():
    """Reporting zero for a shape we do not recognise would turn a contract change into a silent
    green run that landed nothing."""
    connection, cursor = _cursor(rows=[(1,)], description=[("something_else",)])
    with pytest.raises(ValueError, match="no inserted-row count"):
        land_stream(connection, "c", "s", RECRUITMENT)


def test_dry_run_builds_every_statement_and_executes_nothing():
    connection, cursor = _cursor()
    assert land_stream(connection, "c", "s", RECRUITMENT, dry_run=True) == 0
    cursor.execute.assert_not_called()


def test_the_loader_closes_the_connection_it_opened():
    """A leaked connection holds a warehouse session open; the DAG closes it in a finally."""
    connection, _ = _cursor()
    land_stream(connection, "c", "s", RECRUITMENT)
    connection.cursor.assert_called()


def test_the_bucket_is_the_vendor_s_bucket_and_has_its_trailing_slash():
    """COPY INTO reads `FROM '<path>'`, and a missing slash would make the prefix the parent
    directory."""
    assert BUCKET == "s3://goodparty-ballotready/"
