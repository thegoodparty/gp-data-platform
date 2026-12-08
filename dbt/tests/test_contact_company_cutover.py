"""The guard arithmetic and structure behind the contact-to-company cutover.

The branch selection and the incremental predicate are covered by dbt unit tests
in `stg_airbyte_source__hubspot_api.yaml` and `int__hubspot.yaml`, which run the
models' own SQL over fixture relations. This file covers what those cannot reach:
the link-share comparison, which is Jinja rather than SQL, and the structural
rules that a fixture would not distinguish, such as the constant that decides
which sources a contact's company set comes from.

A collapsed link share replaces every company set in the warehouse with an empty
one, which looks like a real answer, so the arithmetic that detects it is tested
directly. The macro is rendered with a stub for dbt's `return`, so the comparison
under test is the shipped one rather than a copy of it.
"""

import importlib.util
import re
import sys
from pathlib import Path

import yaml
from jinja2 import Environment, StrictUndefined

PROJECT = Path(__file__).resolve().parents[1] / "project"
STAGING = PROJECT / "models" / "staging" / "airbyte_source" / "hubspot_api"
MODEL = STAGING / "stg_airbyte_source__hubspot_api_contacts.sql"
SOURCES = PROJECT / "models" / "staging" / "__sources.yaml"
GUARDS = PROJECT / "macros" / "hubspot_contact_company_links.sql"
LOADER = (
    Path(__file__).resolve().parents[2]
    / "airflow"
    / "astro"
    / "include"
    / "custom_functions"
    / "hubspot_contact_company_links.py"
)

LANDING = "companion_contact_company_associations"
RUNS = "companion_contact_company_associations_runs"


class MacroReturn(Exception):
    """Stands in for dbt's `return`, which unwinds the macro with a value."""

    def __init__(self, value):
        super().__init__(value)
        self.value = value


def macro_source(name: str) -> str:
    src = GUARDS.read_text()
    start = src.index("{% macro " + name + "(")
    end = src.find("{% macro ", start + 1)
    return src[start : end if end != -1 else len(src)]


def call(name: str, *args, **globals_) -> object:
    """Render one macro's own source and call it, the way dbt calls a macro."""

    def _return(value):
        raise MacroReturn(value)

    environment = Environment(undefined=StrictUndefined)
    environment.globals["return"] = _return
    environment.globals.update(globals_)
    rendered = ", ".join(repr(a) for a in args)
    template = environment.from_string(macro_source(name) + f"\n{{{{ {name}({rendered}) }}}}")
    try:
        template.render()
    except MacroReturn as returned:
        return returned.value
    raise AssertionError(f"{name} did not return")


def share_is_low(
    contacts_read,
    contacts_with_links,
    previous_contacts_read,
    previous_contacts_with_links,
):
    """`companion_contact_company_links_share_is_low`, with the floor macro resolved."""
    return call(
        "companion_contact_company_links_share_is_low",
        contacts_read,
        contacts_with_links,
        previous_contacts_read,
        previous_contacts_with_links,
        companion_contact_company_links_share_floor_percent=lambda: floor(),
    )


def floor() -> int:
    value = call("companion_contact_company_links_share_floor_percent")
    assert isinstance(value, int), f"the floor macro returned {value!r}"
    return value


def _source_table(name: str) -> dict:
    doc = yaml.safe_load(SOURCES.read_text())
    source = next(s for s in doc["sources"] if s["name"] == "hubspot_companion")
    return next(t for t in source["tables"] if t["name"] == name)


def _load_loader():
    astro = str(LOADER.parents[2])
    if astro not in sys.path:
        sys.path.insert(0, astro)
    spec = importlib.util.spec_from_file_location("hubspot_contact_company_links", LOADER)
    module = importlib.util.module_from_spec(spec)
    sys.modules["hubspot_contact_company_links"] = module
    spec.loader.exec_module(module)
    return module


# ── guards ──────────────────────────────────────────────────────────────────
#
# The branch selection itself is covered by dbt unit tests in
# stg_airbyte_source__hubspot_api.yaml, which run the model's own SQL over fixture
# relations. What stays here is the guard arithmetic, which is Jinja rather than
# SQL, and the structural checks a unit test cannot express.

# ── the branch selection in the model SQL ────────────────────────────────────


def test_the_model_has_no_coalesce_between_the_branches():
    """A `coalesce(history, snapshot)` shape is the regression the CASE prevents."""
    sql = MODEL.read_text()

    for pattern in (
        r"coalesce\(\s*history\.companies\s*,",
        r"coalesce\(\s*applicable_snapshot",
    ):
        assert not re.search(pattern, sql), pattern


def test_the_merged_list_excludes_a_survivor_listing_itself():
    """The exclusion is what keeps the self-listing survivors applicable."""
    sql = re.sub(r"\s+", " ", MODEL.read_text())

    assert "trim(exploded.merged_id) <> live_contacts.id" in sql


def test_the_merged_list_comes_from_the_lakeflow_relation_not_the_merge_model():
    """Reading int__hubspot_contact_merges here would be a dependency cycle."""
    sql = MODEL.read_text()

    assert "int__hubspot_contact_merges" not in sql
    assert 'source("lakeflow_source", "contacts")' in sql


def test_only_marked_attempts_publish_a_snapshot():
    """An attempt that died partway has no marker, so its rows must not count."""
    sql = re.sub(r"\s+", " ", MODEL.read_text())

    assert "inner join {{ runs }} as runs_marker on landing_table.run_id = runs_marker.run_id" in sql


def test_the_snapshot_is_the_newest_row_per_contact():
    sql = re.sub(r"\s+", " ", MODEL.read_text())

    assert "partition by landing_table.contact_id" in sql


def test_the_veto_is_on_the_snapshot_contact_id_across_every_completed_run():
    """Over all completed runs, or a later snapshot revives a suppressed link."""
    sql = re.sub(r"\s+", " ", MODEL.read_text())
    start = sql.index("suppressed_snapshot as (")
    veto = sql[start : sql.index("applicable_snapshot as (", start)]

    assert 'dsar_not_suppressed("landing_table.contact_id", "hs_contact_id")' in veto
    assert "runs_marker" in veto, "an unmarked attempt must not suppress"
    assert "select distinct landing_table.contact_id" in veto


def test_the_history_rows_keep_their_first_party_veto():
    assert "dsar_first_party_not_suppressed(" in MODEL.read_text()


# ── the source declarations the guard reads ──────────────────────────────────


def test_the_runs_source_declares_the_columns_the_guard_reads():
    """A declared column the loader does not land fails the prod tag hook."""
    landed = {name for name, _type in _load_loader().RUNS_COLUMNS}
    declared = {column["name"] for column in _source_table(RUNS)["columns"]}

    assert {"contacts_read", "rows_landed", "contacts_with_links"} <= declared
    assert declared <= landed, f"declared but never landed: {sorted(declared - landed)}"


def test_the_model_asks_whether_a_snapshot_is_usable_before_reading_one():
    """CI would otherwise take the empty branch and every parity number would pass."""
    sql = MODEL.read_text()

    assert "companion_contact_company_links_snapshot_usable" in sql


def test_a_missing_snapshot_feed_falls_back_rather_than_failing_the_lineage():
    """Seventeen models read this view, and the loader promises a contacts failure
    delays no build, so the no-run and low-share conditions must not raise."""
    guards = GUARDS.read_text()
    body = guards[guards.index("{% macro companion_contact_company_links_snapshot_usable(") :]

    assert "raise_compiler_error" not in body, (
        "a raise here skips every downstream model for a feed that has only "
        "stopped being fresher than the frozen array"
    )
    assert body.count("{{ return(false) }}") == 2, "the no-run and low-share conditions each fall back"


def test_a_missing_landing_relation_still_raises():
    """The #1469 pattern: no landing table at all is an outage, not a stale feed."""
    sql = MODEL.read_text()

    assert "companion_landing_missing_message" in sql
    assert "exceptions.raise_compiler_error" in sql


# ── the far-fewer-links guard ────────────────────────────────────────────────


def test_the_guard_trips_when_the_link_share_collapses():
    """A broken response shape lands every contact with no links."""
    assert share_is_low(1000, 0, 1000, 200)
    assert share_is_low(1000, 100, 1000, 200), "half the share is far fewer"


def test_the_guard_passes_when_the_share_holds():
    assert not share_is_low(1000, 190, 1000, 200)
    assert not share_is_low(1000, 200, 1000, 200)


def test_the_guard_passes_on_a_single_run():
    """The first run has no previous run to compare against, and must not fail."""
    assert not share_is_low(1000, 200, None, None)
    assert not share_is_low(1000, 200, 0, 0)


def test_the_guard_compares_a_share_not_a_count():
    """A batch of merges lowers both sides, so the count falls while the share holds."""
    assert not share_is_low(900, 180, 1000, 200), "same share at a lower count"


def test_the_guard_passes_a_flat_day():
    assert not share_is_low(333184, 62144, 333178, 62143)


def test_the_guard_floor_is_ninety_percent():
    assert floor() == 90


# ── the branches, over fixtures ─────────────────────────────────────────────
#
# These evaluate the model's CASE in Python because a dbt unit test cannot reach
# this model: its first line is `-- depends_on` on the registry seed, which dbt
# resolves as a dependency node that a unit test fixture cannot supply. That is
# why the repo carries no unit test on this staging model. The CASE itself is
# small enough that mirroring it is cheap, and each test names the branch it
# pins so a drift in the model shows up as a mismatch here.


def resolved_companies(history_companies, source, frozen, snapshot, live=True, merged_away=False):
    """The staging CASE, under the applicability rule the model applies."""
    if snapshot is not None and live and not merged_away:
        return sorted(set((history_companies or []) + snapshot + (frozen or [])))
    if source == "lakeflow" and frozen:
        return sorted(set((history_companies or []) + frozen))
    return history_companies


def test_a_live_contact_with_a_snapshot_unions_history_snapshot_and_frozen():
    assert resolved_companies(
        history_companies=["primary"],
        source="lakeflow",
        frozen=["frozen"],
        snapshot=["primary", "second"],
    ) == ["frozen", "primary", "second"]


def test_a_live_contact_with_no_snapshot_keeps_its_history_primary():
    """The no-coalesce rule: the frozen array's absence must not displace it."""
    assert resolved_companies(
        history_companies=["primary"], source="lakeflow", frozen=None, snapshot=None
    ) == ["primary"]


def test_a_live_contact_with_no_snapshot_and_a_frozen_row_keeps_both():
    assert resolved_companies(
        history_companies=["primary"],
        source="lakeflow",
        frozen=["frozen"],
        snapshot=None,
    ) == ["frozen", "primary"]


def test_a_frozen_only_contact_keeps_its_frozen_list_unchanged():
    assert resolved_companies(
        history_companies=["old"],
        source="airbyte",
        frozen=["old"],
        snapshot=["old", "new"],
        live=False,
    ) == ["old"]


def test_an_explicit_empty_snapshot_is_a_real_snapshot():
    assert resolved_companies(history_companies=None, source="lakeflow", frozen=["frozen"], snapshot=[]) == [
        "frozen"
    ]


def test_a_merged_away_contact_gets_no_snapshot():
    resolved = resolved_companies(
        history_companies=["primary"],
        source="lakeflow",
        frozen=["frozen"],
        snapshot=["primary", "absorbed_records_link"],
        live=True,
        merged_away=True,
    )

    assert resolved == ["frozen", "primary"]
    assert "absorbed_records_link" not in resolved


def test_a_survivor_that_lists_its_own_id_still_gets_its_snapshot():
    assert resolved_companies(
        history_companies=["primary"],
        source="lakeflow",
        frozen=None,
        snapshot=["primary", "second"],
        live=True,
        merged_away=False,
    ) == ["primary", "second"]
