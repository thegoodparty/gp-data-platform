"""Contracts for the Stripe loader landing tables and their declarations.

Four failures worth a test here, each silent without one.

A stream table the source declares a column the loader never lands for fails the
first production build after the table appears, because the tag hook raises on a
declared column missing from prod. The declaration is derived from the loader's
own `STREAM_COLUMNS`, so the two cannot drift.

The macro's per-stream column list has to stay in the loader's order or the
positional union against the frozen table binds values into the wrong columns.

The landing tables hold person identifiers (email, name, phone, billing address)
so the DSAR sweep has to reach them; the frozen copy alone misses a customer who
first appears after the 2026-11-16 freeze.

The sensitive declarations have to reach the shipped tables, because a mask with
no tag behind it fails open rather than closed.
"""

import ast
import importlib.util
import sys
from pathlib import Path

import yaml

REPO = Path(__file__).resolve().parents[2]
SOURCES = REPO / "dbt" / "project" / "models" / "staging" / "__sources.yaml"
MACRO = REPO / "dbt" / "project" / "macros" / "stripe_stream_records.sql"
LOADER = REPO / "airflow" / "astro" / "include" / "custom_functions" / "stripe_api.py"
SWEEP = REPO / ".claude" / "skills" / "dsar-deletion" / "scope_subject.py"
PROJECT = REPO / "dbt" / "project"
DBT_PROJECT = PROJECT / "dbt_project.yml"


def _load_loader_columns() -> dict[str, tuple[tuple[str, str], ...]]:
    """Read `STREAM_COLUMNS` from the loader source, without importing it.

    The loader imports requests and the Databricks connector, neither of which is
    installed in the dbt environment; the literal is the contract, so parse it.
    """
    tree = ast.parse(LOADER.read_text())
    for node in tree.body:
        if not isinstance(node, ast.AnnAssign) and not isinstance(node, ast.Assign):
            continue
        target = node.target if isinstance(node, ast.AnnAssign) else node.targets[0]
        if getattr(target, "id", None) == "STREAM_COLUMNS" and node.value is not None:
            value = ast.literal_eval(node.value)
            assert isinstance(value, dict)
            return value
    raise AssertionError("STREAM_COLUMNS not found in the loader")


def _source_tables() -> dict[str, dict]:
    doc = yaml.safe_load(SOURCES.read_text())
    stripe = next(s for s in doc["sources"] if s["name"] == "stripe")
    return {table["name"]: table for table in stripe["tables"]}


def _load_sweep():
    spec = importlib.util.spec_from_file_location("scope_subject", SWEEP)
    assert spec is not None and spec.loader is not None, f"no loader for {SWEEP}"
    module = importlib.util.module_from_spec(spec)
    sys.modules["scope_subject"] = module
    spec.loader.exec_module(module)
    return module


def _loader_metadata_columns() -> tuple[str, ...]:
    return ("run_id", "extracted_at", "payload_hash", "loaded_at")


def test_every_stream_table_declares_the_loader_stamps_and_its_frozen_columns():
    """The landed table is the loader stamps around the frozen business columns."""
    loader_columns = _load_loader_columns()
    tables = _source_tables()
    markers = {name for name in tables if name.startswith("stripe_stream_runs_")}
    base = set(tables) - {"stripe_stream_runs"} - markers
    assert base == set(loader_columns), "one declared table per stream"

    for stream, columns in loader_columns.items():
        declared = [c["name"] for c in tables[stream]["columns"]]
        expected = [*_loader_metadata_columns()[:3], *(n for n, _t in columns), "loaded_at"]
        assert declared == expected, f"{stream}: declared columns differ from what the loader lands"


def test_every_stream_table_declares_a_sensitive_tag_where_the_frozen_table_has_one():
    """The raw copy is what the mask propagates from; a missing tag is unmasked PII."""
    frozen = yaml.safe_load(SOURCES.read_text())
    finance = next(s for s in frozen["sources"] if s["name"] == "airbyte_source_finance")
    expected = {}
    for table in finance["tables"]:
        name = table["name"]
        if not name.startswith("stripe_api_"):
            continue
        stream = name[len("stripe_api_") :]
        expected[stream] = {
            column["name"]: column["config"]["meta"]["sensitive"]
            for column in (table.get("columns") or [])
            if ((column.get("config") or {}).get("meta") or {}).get("sensitive")
        }

    tables = _source_tables()
    for stream, wanted in expected.items():
        declared = {
            column["name"]: column["config"]["meta"]["sensitive"]
            for column in tables[stream]["columns"]
            if ((column.get("config") or {}).get("meta") or {}).get("sensitive")
        }
        assert declared == wanted, f"{stream}: sensitive declarations differ from the frozen table"


def test_the_macro_lists_every_column_in_the_loader_order():
    """The union is positional, so a reordered list binds values into the wrong columns."""
    loader_columns = _load_loader_columns()
    source = MACRO.read_text()
    for stream, columns in loader_columns.items():
        start = source.index(f'"{stream}": (')
        end = source.index("),", start)
        names = ast.literal_eval("(" + source[source.index("(", start) + 1 : end] + ")")
        assert tuple(names) == tuple(n for n, _t in columns), f"{stream}: macro columns drifted"


def test_the_newest_row_decides_is_deleted_for_the_streams_that_have_it():
    """A later live re-list has to clear a previous tombstone, so the newest row decides."""
    loader_columns = _load_loader_columns()
    with_deleted = {s for s, cols in loader_columns.items() if any(n == "is_deleted" for n, _t in cols)}
    assert with_deleted == {
        "customers",
        "invoice_items",
        "invoices",
        "plans",
        "prices",
        "products",
        "subscriptions",
    }
    source = MACRO.read_text()
    assert "max(cast(is_deleted as int))" not in source
    assert "_side = 'frozen' and _frozen_deletion_trusted" in source


def test_a_missing_landing_table_logs_and_reads_the_frozen_rows_instead_of_raising():
    """The cutover can merge before the loader's first run; a build must not fail on it."""
    source = MACRO.read_text()
    assert "raise_compiler_error" not in source
    assert "stripe_landing_must_exist" not in source


def test_every_stream_has_its_own_freshness_marker_entry():
    """A stream table's newest extracted_at only moves when a row changed, so a healthy
    steady-state re-list would look stale. Each stream gets its own marker entry over
    stripe_stream_runs with a stream filter, so a stream that fails every day is visible."""
    loader_columns = _load_loader_columns()
    tables = _source_tables()
    markers = {name: t for name, t in tables.items() if name.startswith("stripe_stream_runs_")}
    assert set(markers) == {f"stripe_stream_runs_{s}" for s in loader_columns}
    for stream in loader_columns:
        marker = markers[f"stripe_stream_runs_{stream}"]
        assert marker["identifier"] == "stripe_stream_runs"
        config = marker["config"]
        assert config["loaded_at_field"] == "completed_at"
        assert config["freshness"]["filter"].strip() == f"stream = '{stream}'"
        assert tables[stream]["config"]["freshness"] is None


def test_the_dsar_sweep_probes_the_landed_stripe_customers():
    sweep = _load_sweep()
    probes = sweep.build_probes("First Last", "someone@example.com", "555-555-5555", "1 Example St")
    sources = [source for _group, source, _sql in probes]

    assert "raw.stripe.customers" in sources
    assert "airbyte_source_finance.stripe_api_customers" in sources, "the frozen copy still exists"


def test_the_stripe_sweep_probe_reads_the_whole_landing_not_its_newest_row():
    """A row a later snapshot dropped must stay reachable, or a suppressed id revives."""
    sweep = _load_sweep()
    probes = sweep.build_probes("First Last", "someone@example.com", "555-555-5555", "1 Example St")
    sql = next(sql for _group, source, sql in probes if source == "raw.stripe.customers")
    assert "raw.stripe.customers" in sql
    assert "group by id" in sql.lower()


def test_the_stripe_sweep_probe_matches_on_phone_and_email_too():
    sweep = _load_sweep()
    probes = sweep.build_probes("First Last", "someone@example.com", "555-555-5555", "1 Example St")
    sql = next(sql for _group, source, sql in probes if source == "raw.stripe.customers")
    assert "email" in sql
    assert "phone" in sql
