"""Every `sensitive` declaration must be one the prod hook can actually write.

The hook stamps the raw columns the source YAML declares, and propagation
carries the masks down from there. It writes only to the (catalog, schema) pairs
its own `sensitive_tag_scope()` decides, and a declaration anywhere else is
skipped in silence, which is how `raw.hubspot` and `scratch_l2_commercial` went
untagged while their YAML said otherwise. This test is the error that silence
was missing: it fails the PR that adds a declaration the hook cannot reach.

The scope is not copied here. The macro's own source is rendered with a stub for
`return`, so the check and the hook read one definition and a scope change
reaches both without a second edit. No warehouse, no dbt, no target.
"""

import os
from pathlib import Path

import yaml
from jinja2 import Environment, StrictUndefined
from jinja2.ext import do

PROJECT = Path(__file__).resolve().parents[1] / "project"
MACROS = PROJECT / "macros" / "apply_source_sensitive_tags.sql"
DBT_PROJECT = PROJECT / "dbt_project.yml"


class MacroReturn(Exception):
    """Stands in for dbt's `return`, which unwinds the macro with a value."""

    def __init__(self, value):
        super().__init__(value)
        self.value = value


def macro_source(name: str) -> str:
    src = MACROS.read_text()
    start = src.index("{% macro " + name + "(")
    end = src.find("{% macro ", start + 1)
    return src[start : end if end != -1 else len(src)]


def env(**globals_) -> Environment:
    """A Jinja env with dbt's `return`, plus anything the macro under test calls."""
    environment = Environment(extensions=[do], undefined=StrictUndefined)

    def _return(value):
        raise MacroReturn(value)

    environment.globals["return"] = _return
    environment.globals.update(globals_)
    return environment


def call(name: str, *args, **globals_) -> object:
    """Render one macro's own source and call it, the way dbt calls a macro."""
    rendered = args and ", ".join(f"'{a}'" for a in args) or ""
    template = env(**globals_).from_string(macro_source(name) + f"\n{{{{ {name}({rendered}) }}}}")
    try:
        return template.render()
    except MacroReturn as returned:
        return returned.value


def scope() -> list:
    pairs = call("sensitive_tag_scope")
    assert isinstance(pairs, list)
    return pairs


def whole_catalogs() -> list:
    catalogs = call("sensitive_tag_scope_catalogs")
    assert isinstance(catalogs, list)
    return catalogs


def accepted() -> dict:
    """Grandfathered declarations: (catalog, schema, table) -> the columns allowed there."""
    allowed = call("sensitive_tag_scope_exceptions")
    assert isinstance(allowed, dict) and allowed, "the exception list must not be empty"
    return allowed


def in_scope(database: str, schema: str) -> bool:
    """The macro's own answer, given the two lists it reads as they are."""
    answer = call(
        "is_sensitive_tag_in_scope",
        database,
        schema,
        sensitive_tag_scope=scope,
        sensitive_tag_scope_catalogs=whole_catalogs,
    )
    assert answer in (True, False), f"is_sensitive_tag_in_scope returned {answer!r}"
    return answer


def project_vars() -> dict:
    return (yaml.safe_load(DBT_PROJECT.read_text()) or {}).get("vars") or {}


def source_files() -> list[Path]:
    """Every dbt YAML carrying a top-level `sources:` block."""
    return [p for p in sorted(PROJECT.glob("models/**/*.y*ml")) if "\nsources:" in "\n" + p.read_text()]


def sources(path: Path, variables: dict) -> list[dict]:
    """The file's sources, with the Jinja dbt would render (`var`, `env_var`).

    Project vars only, so this checks the committed defaults. A run that
    overrides `lakeflow_hubspot_landing_schema` or its companion to point at
    another catalog is not covered here; an override inside `raw` still is,
    because the whole catalog is in scope.
    """
    environment = Environment(undefined=StrictUndefined)
    environment.globals["var"] = lambda name, default=None: variables.get(name, default)
    environment.globals["env_var"] = lambda name, default=None: os.environ.get(name, default)
    return (yaml.safe_load(environment.from_string(path.read_text()).render()) or {}).get("sources") or []


def declarations() -> list[dict]:
    """Every `sensitive` column declaration in the project, with where it is written."""
    variables = project_vars()
    found = []
    for path in source_files():
        for source in sources(path, variables):
            database = source.get("database") or "goodparty_data_catalog"
            for table in source.get("tables") or []:
                for column in table.get("columns") or []:
                    meta = ((column.get("config") or {}).get("meta")) or {}
                    if meta.get("sensitive"):
                        found.append(
                            {
                                "catalog": database,
                                "schema": source["schema"],
                                "table": table.get("identifier") or table["name"],
                                "column": column["name"],
                                "value": meta["sensitive"],
                                "file": str(path.relative_to(PROJECT)),
                            }
                        )
    return found


def grandfathered(d: dict) -> bool:
    """Is this declaration named, column by column, in the macro's exception list?"""
    return d["column"] in accepted().get((d["catalog"], d["schema"], d["table"]), [])


def test_every_declaration_is_one_the_hook_can_write():
    found = declarations()
    assert found, "no source declarations were read: the walk is broken, not the YAML"
    unreachable = sorted(
        f"{d['catalog']}.{d['schema']}.{d['table']}.{d['column']} "
        f"(sensitive: {d['value']}) declared in {d['file']}"
        for d in found
        if not in_scope(d["catalog"], d["schema"]) and not grandfathered(d)
    )
    assert not unreachable, (
        "the prod hook writes only the schemas in sensitive_tag_scope(), so these "
        "declared columns would be skipped and every mask derived from them would be "
        "missing:\n  " + "\n  ".join(unreachable)
    )


def test_a_grandfathered_table_cannot_take_a_new_column():
    """The exceptions are exact declarations, so a new column there is a new finding."""
    unreachable = {
        (d["catalog"], d["schema"], d["table"], d["column"])
        for d in declarations()
        if not in_scope(d["catalog"], d["schema"])
    }
    extra = sorted(
        key for key in unreachable if key[0:3] in accepted() and key[3] not in accepted()[key[0:3]]
    )
    assert not extra, (
        "these columns sit on a grandfathered table but are not named in the exception "
        f"list, so nothing would tag them: {extra}"
    )


def test_an_accepted_exception_still_has_a_declaration_behind_it():
    """A stale entry hides the next real finding, so it fails once its reason goes."""
    unreachable = {
        (d["catalog"], d["schema"], d["table"], d["column"])
        for d in declarations()
        if not in_scope(d["catalog"], d["schema"])
    }
    stale = sorted(
        f"{table_key}.{column}"
        for table_key, columns in accepted().items()
        for column in columns
        if (*table_key, column) not in unreachable
    )
    assert not stale, (
        "grandfathered, but nothing declares a sensitive column there any more, so the "
        f"reason has expired: {stale}"
    )


def test_the_walk_reads_every_source_file():
    """A file the walk misses is a file whose declarations CI cannot see."""
    names = {path.name for path in source_files()}
    expected = {
        "__sources.yaml",
        "__gp_api_pg.yaml",
        "__source_dsar.yaml",
        "__sources_governance.yaml",
        "__l2_commercial.yaml",
    }
    assert expected <= names, f"source files the walk no longer reads: {sorted(expected - names)}"


def test_the_scope_covers_every_schema_of_a_whole_catalog():
    """`raw` is one schema per source, so a source arriving as a new schema is covered."""
    for schema in ("hubspot", "amplitude", "a_schema_no_source_uses_yet"):
        assert in_scope("raw", schema)


def test_a_pair_outside_the_scope_is_not_written():
    """The federated catalog is what this protects: a stray declaration cannot widen it."""
    assert not in_scope("gp_api_pg", "public")
    assert not in_scope("goodparty_data_catalog", "sandbox")
    assert not in_scope("segment_storage", "a_schema_no_source_uses_yet")
    assert not in_scope("gp_api_prod_catalog", "public")


def test_a_whole_catalog_does_not_sweep_in_the_schemas_dbt_builds():
    """Membership is a pair or a named catalog, never a schema name on its own."""
    assert in_scope("goodparty_data_catalog", "airbyte_source")
    assert not in_scope("goodparty_data_catalog", "mart_gp_api")
    assert not in_scope("goodparty_data_catalog", "dbt")


def test_a_catalog_in_scope_whole_is_not_also_listed_pair_by_pair():
    """Two ways to say the same thing drift apart; `raw` is said once."""
    assert all(catalog != "raw" for catalog, _schema in scope())
