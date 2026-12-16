"""Contracts for the contact-to-company landing table's declarations.

Two failures worth a test here, both of which are silent without one.

A landing table a DSAR sweep cannot find is a person whose suppression never reaches the model
that joins it. The rule is #1427 and #1472: a new table holding person identifiers joins the
sweep in the same PR that lands it, not after.

A source declaration that names a column the loader does not land is a build that fails on the
first `dbt build` after the loader creates the table, because the production tag hook raises on a
declared column that is missing. Derived from the loader rather than a copied list, so the two
cannot drift.

The SQL's own validity and the model that reads this table are PR 2's, so nothing here asserts
either.
"""

import importlib.util
import sys
from pathlib import Path

import yaml

REPO = Path(__file__).resolve().parents[2]
SOURCES = REPO / "dbt" / "project" / "models" / "staging" / "__sources.yaml"
LOADER = REPO / "airflow" / "astro" / "include" / "custom_functions" / "hubspot_contact_company_links.py"
SWEEP = REPO / ".claude" / "skills" / "dsar-deletion" / "scope_subject.py"

LANDING = "companion_contact_company_associations"
RUNS = "companion_contact_company_associations_runs"
# The sweep names a probe by the relation it queries, so this is its label for the landing table.
SWEEP_SOURCE = f"raw.hubspot.{LANDING}"


def _load_module(name: str, path: Path):
    """Import a repo module from its path.

    Registered in `sys.modules` before it is executed, because a frozen dataclass resolves its
    own module to build the class and cannot find one that is not registered.
    """
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None, f"no loader for {path}"
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def _load_loader():
    """The loader module, imported so `LANDING_COLUMNS` is evaluated rather than regexed."""
    astro = str(LOADER.parents[2])
    if astro not in sys.path:
        sys.path.insert(0, astro)
    return _load_module("hubspot_contact_company_links", LOADER)


def _load_sweep():
    return _load_module("scope_subject", SWEEP)


class _FakeRows:
    """Just enough of a DataFrame for the retired-relation check."""

    def __init__(self, rows):
        self._rows = rows

    def iterrows(self):
        return iter([(i, r) for i, r in enumerate(self._rows)])


class _FakeCatalog:
    """Returns one fixed row, or none, whatever SQL it is handed."""

    def __init__(self, rows):
        self._rows = rows

    def run_query(self, sql):
        return _FakeRows(self._rows)


def test_a_still_present_retired_table_is_reported_as_not_swept():
    """The sweep no longer reads the frozen tables, so a run must say so while they exist."""
    sweep = _load_sweep()
    present = sweep.existing_retired(
        _FakeCatalog([{"table_schema": "airbyte_source", "table_name": "hubspot_api_contacts"}])
    )
    assert any("hubspot_api_contacts" in table for table, _ in present)


def test_the_not_swept_list_is_empty_once_the_tables_are_dropped():
    """The warning has to clear itself once batch 2 drops the relations, not nag forever."""
    sweep = _load_sweep()
    assert sweep.existing_retired(_FakeCatalog([])) == []


def _source_table(name: str) -> dict:
    doc = yaml.safe_load(SOURCES.read_text())
    source = next(s for s in doc["sources"] if s["name"] == "hubspot")
    return next(t for t in source["tables"] if t["name"] == name)


def test_both_tables_are_declared_under_the_companion_source():
    """One source, because both land in `raw.hubspot` beside Lakeflow's tables and the prefix
    keeps them from colliding with one."""
    assert _source_table(LANDING)["name"] == LANDING
    assert _source_table(RUNS)["name"] == RUNS


def test_every_column_the_source_declares_is_one_the_loader_lands():
    """The production tag hook raises on a declared column missing from the table, and this PR
    does not add sensitive tags, but the same drift would break the model's column list."""
    loader = _load_loader()
    landed = {name for name, _type in loader.LANDING_COLUMNS}
    declared = {column["name"] for column in _source_table(LANDING)["columns"]}

    missing = declared - landed
    assert not missing, f"declared but the loader never lands: {sorted(missing)}"
    assert declared == landed, f"landed but undeclared: {sorted(landed - declared)}"


def test_the_runs_declaration_covers_the_marker_columns_the_loader_writes():
    loader = _load_loader()
    declared = {column["name"] for column in _source_table(RUNS)["columns"]}

    assert declared <= {name for name, _type in loader.RUNS_COLUMNS}
    assert {"run_id", "completed_at"} <= declared


def test_no_sensitive_tag_is_declared_here():
    """Sensitive tags belong to PR 2, with the model that reads the table. Declaring one now
    would stamp a raw column before anything consumes it."""
    for name in (LANDING, RUNS):
        for column in _source_table(name)["columns"]:
            assert "databricks_tags" not in column, column["name"]
            assert not ((column.get("config") or {}).get("meta") or {}).get("sensitive"), column["name"]


def test_the_dsar_sweep_probes_the_landing_table():
    """#1427 and #1472: a new table holding person identifiers joins the sweep when it ships."""
    sweep = _load_sweep()
    probes = sweep.build_probes("First Last", "someone@example.com", "555-555-5555", "1 Example St")
    sources = [source for _group, source, _sql in probes]

    assert SWEEP_SOURCE in sources


def test_the_sweep_probe_finds_the_contact_id_through_both_contact_copies():
    """The landing table carries no name, email or phone, so the sweep resolves it through the
    contact ids. A person who first appears after the Airbyte freeze exists only in Lakeflow, so
    resolving through the frozen copy alone would miss exactly the people this table serves."""
    sweep = _load_sweep()
    probes = sweep.build_probes("First Last", "someone@example.com", "555-555-5555", "1 Example St")
    sql = next(sql for _group, source, sql in probes if source == SWEEP_SOURCE)

    assert "raw.hubspot.companion_contact_company_associations" in sql
    assert "archives.snapshot__hubspot_api_contacts_20261210" in sql
    assert "raw.hubspot.contacts" in sql
    assert "airbyte_source.hubspot_api_contacts" not in sql


def test_the_sweep_anchor_reaches_lakeflow_contacts_for_an_exact_surname():
    """Without it the anchor reports a clean sweep for a person who only exists in Lakeflow."""
    sweep = _load_sweep()

    anchors = sweep.build_anchors("First Last")

    assert "raw.hubspot.contacts" in anchors[0][2]


def test_the_landing_table_is_read_whole_rather_than_at_its_newest_row():
    """A per-contact filter has to reach an id a later snapshot dropped, or a suppressed link
    could survive in an older row the model still unions."""
    sweep = _load_sweep()
    probes = sweep.build_probes("First Last", "someone@example.com", "555-555-5555", "1 Example St")
    sql = next(sql for _group, source, sql in probes if source == SWEEP_SOURCE)

    assert "group by contact_id" in sql.lower()
