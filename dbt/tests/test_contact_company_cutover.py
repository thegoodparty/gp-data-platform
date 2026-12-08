"""The far-fewer-links guard's arithmetic, rendered from the shipped macro.

A dbt unit test cannot run `stg_airbyte_source__hubspot_api_contacts`: its registry
loop issues a `run_query` while the model compiles, which dbt does not execute for a
unit test. The branch behaviour is therefore proved by the CI data comparison on the
PR, not here.
"""

from pathlib import Path

from jinja2 import Environment, StrictUndefined

PROJECT = Path(__file__).resolve().parents[1] / "project"
GUARDS = PROJECT / "macros" / "hubspot_contact_company_links.sql"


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


def test_the_guard_trips_when_the_link_share_collapses():
    """A broken response shape lands every contact with no links."""
    assert share_is_low(1000, 0, 1000, 200)
    assert share_is_low(1000, 100, 1000, 200)


def test_the_guard_passes_when_the_share_holds():
    assert not share_is_low(1000, 190, 1000, 200)
    assert not share_is_low(1000, 200, 1000, 200)


def test_the_guard_passes_on_a_single_run():
    """The first run has no previous run to compare against, and must not fail."""
    assert not share_is_low(1000, 200, None, None)
    assert not share_is_low(1000, 200, 0, 0)


def test_the_guard_compares_a_share_not_a_count():
    """A batch of merges lowers both sides, so the count falls while the share holds."""
    assert not share_is_low(900, 180, 1000, 200)


def test_the_guard_passes_a_flat_day():
    assert not share_is_low(333184, 62144, 333178, 62143)


def snapshot_usable(rows, model_name="model"):
    """`snapshot_usable`, with `run_query` stubbed to the given marker rows."""

    class _Result:
        def __init__(self, rows):
            self.rows = rows

    return call(
        "companion_contact_company_links_snapshot_usable",
        model_name,
        "runs_table",
        run_query=lambda _sql: _Result(rows),
        log=lambda *a, **k: None,
        companion_contact_company_links_share_is_low=lambda *a: False,
    )


def test_the_snapshot_applies_with_no_completed_run():
    """No marker means no read finished, so nothing applies."""
    assert snapshot_usable([]) is False


def test_the_snapshot_applies_on_exactly_one_run():
    """One run is enough; there is no previous share to compare against."""
    one = [("r1", "2026-12-08 11:30:00", 300000, 60000)]

    assert snapshot_usable(one) is True
