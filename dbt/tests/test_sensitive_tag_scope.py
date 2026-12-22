"""Fails the PR that declares a `sensitive` column the prod hook cannot write.

The hook writes only to the schemas its own `sensitive_tag_scope()` decides, and
skips anything else in silence. The scope is not copied here: the macro's own
source is rendered with a stub for dbt's `return`, so both read one definition.
No warehouse, no dbt, no target.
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
    """A Jinja env with dbt's `return`, plus whatever the macro under test calls."""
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
    """The (catalog, schema) pairs the macro accepts as unreachable, with reasons."""
    allowed = call("sensitive_tag_scope_exceptions")
    assert isinstance(allowed, dict) and allowed, "the exception list must not be empty"
    return allowed


def in_scope(database: str, schema: str) -> bool:
    """The macro's own answer, with the lists it reads passed in as it reads them."""
    answer = call(
        "is_sensitive_tag_in_scope",
        database,
        schema,
        sensitive_tag_scope=scope,
        sensitive_tag_scope_catalogs=whole_catalogs,
    )
    assert isinstance(answer, bool), f"is_sensitive_tag_in_scope returned {answer!r}"
    return answer


def project_vars() -> dict:
    return (yaml.safe_load(DBT_PROJECT.read_text()) or {}).get("vars") or {}


def source_files() -> list[Path]:
    """Every dbt YAML carrying a top-level `sources:` block."""
    return [p for p in sorted(PROJECT.glob("models/**/*.y*ml")) if "\nsources:" in "\n" + p.read_text()]


def sources(path: Path, variables: dict) -> list[dict]:
    """The file's sources, with the Jinja dbt would render (`var`, `env_var`).

    Project vars only, so this covers the committed defaults; an override that
    keeps a schema inside `raw` is still in scope.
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


def test_every_declaration_is_one_the_hook_can_write():
    found = declarations()
    assert found, "no source declarations were read: the walk is broken, not the YAML"
    unreachable = sorted(
        f"{d['catalog']}.{d['schema']}.{d['table']}.{d['column']} "
        f"(sensitive: {d['value']}) declared in {d['file']}"
        for d in found
        if not in_scope(d["catalog"], d["schema"]) and (d["catalog"], d["schema"]) not in accepted()
    )
    assert not unreachable, (
        "the prod hook writes only the schemas in sensitive_tag_scope(), so these "
        "declared columns would be skipped and every mask derived from them would be "
        "missing:\n  " + "\n  ".join(unreachable)
    )


def test_an_accepted_exception_still_has_a_declaration_behind_it():
    """A stale entry hides the next real finding, so it fails once its reason goes."""
    unreachable = {
        (d["catalog"], d["schema"]) for d in declarations() if not in_scope(d["catalog"], d["schema"])
    }
    stale = sorted(set(accepted()) - unreachable)
    assert not stale, (
        "accepted as unreachable, but nothing declares a sensitive column there any "
        f"more, so the reason has expired: {stale}"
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


def test_every_exception_says_why():
    """An entry with no reason is an unexplained hole in the mask coverage."""
    for pair, reason in accepted().items():
        assert len(pair) == 2, f"{pair} must be a (catalog, schema) pair"
        assert isinstance(reason, str) and reason.strip(), f"{pair} needs a reason"


class _Source(dict):
    """Stands in for a parsed dbt source node: a dict with attribute access."""

    def __getattr__(self, key):
        try:
            return self[key]
        except KeyError as error:
            raise AttributeError(key) from error


def raw_source_tables(nodes: dict) -> object:
    """`declared_raw_source_tables` over a stub graph."""
    template = env(
        graph={"sources": nodes},
        sensitive_tag_scope_catalogs=whole_catalogs,
    ).from_string(macro_source("declared_raw_source_tables") + "\n{{ declared_raw_source_tables() }}")
    try:
        return template.render()
    except MacroReturn as returned:
        return returned.value


def test_classified_covers_every_raw_source_and_nothing_else():
    """Every declared raw table is classified; other catalogs dbt reads are not."""
    nodes = {
        "hubspot": _Source(database="raw", schema="hubspot", identifier="contacts"),
        "amplitude": _Source(database="raw", schema="amplitude", identifier="events"),
        "an_alias": _Source(database="raw", schema="gp_api", identifier="campaign_v2"),
        "airbyte": _Source(database="goodparty_data_catalog", schema="airbyte_source", identifier="x"),
        "segment": _Source(database="segment_storage", schema="gp_api", identifier="y"),
    }
    assert sorted(raw_source_tables(nodes)) == [
        ("raw", "amplitude", "events"),
        ("raw", "gp_api", "campaign_v2"),
        ("raw", "hubspot", "contacts"),
    ]


def _rows(rows: list) -> object:
    """Stands in for a run_query result."""
    return type("Rows", (), {"rows": rows})()


def test_classified_tag_is_a_table_tag():
    captured: list = []
    template = env(run_query=lambda sql: captured.append(sql) or _rows([])).from_string(
        macro_source("set_classified_tag") + "\n{{ set_classified_tag('raw', 'hubspot', 'contacts') }}"
    )
    template.render()
    assert captured == ["alter table `raw`.`hubspot`.`contacts` set tags ('classified' = 'true')"]


def test_current_classified_tables_reads_raw_only():
    """The read is scoped to the whole-catalog scope, and rows become keys."""
    sqls: list = []

    def _query(sql: str) -> object:
        sqls.append(sql)
        return _rows([["raw", "amplitude", "events"], ["raw", "resident_quotes", "real_resident_quotes"]])

    result = call(
        "current_classified_tables",
        run_query=_query,
        sensitive_tag_scope_catalogs=whole_catalogs,
    )
    assert result == {
        ("raw", "amplitude", "events"): True,
        ("raw", "resident_quotes", "real_resident_quotes"): True,
    }
    assert len(sqls) == 1
    assert "tag_name = 'classified'" in sqls[0]
    assert 'catalog_name in ("raw")' in sqls[0]


def test_existing_raw_tables_reads_raw_only():
    """The existence check reads the real column name and is scoped to raw."""
    sqls: list = []

    def _query(sql: str) -> object:
        sqls.append(sql)
        return _rows([["raw", "hubspot", "contacts"]])

    result = call(
        "existing_raw_tables",
        run_query=_query,
        sensitive_tag_scope_catalogs=whole_catalogs,
    )
    assert result == {("raw", "hubspot", "contacts"): True}
    assert len(sqls) == 1
    assert "from system.information_schema.tables" in sqls[0]
    assert 'where table_catalog in ("raw")' in sqls[0]
    assert "catalog_name" not in sqls[0]


def test_classification_runs_even_with_no_sensitive_column_declared():
    """The early return is for an empty hook, not an empty column list."""
    src = MACROS.read_text()
    main = src[src.index("{% macro apply_source_sensitive_tags") : src.index("{% macro sensitive_tag_scope")]
    guard = main.index("{%- if not expected and not classified_candidates -%}")
    assert main.index("declared_raw_source_tables()") < guard
    assert guard < main.index("apply_classified_tags(")


def test_only_the_unclassified_tables_get_an_alter():
    """Already-tagged tables are skipped; every other declared table is written once."""
    captured: list = []
    declared = [
        ("raw", "amplitude", "events"),
        ("raw", "hubspot", "contacts"),
        ("raw", "resident_quotes", "real_resident_quotes"),
    ]

    def _query(sql: str) -> object:
        if "table_tags" in sql:
            return _rows([["raw", "resident_quotes", "real_resident_quotes"]])
        captured.append(sql)
        return _rows([])

    template = env(
        run_query=_query,
        sensitive_tag_scope_catalogs=whole_catalogs,
        declared_raw_source_tables=lambda: declared,
        current_classified_tables=lambda: {("raw", "resident_quotes", "real_resident_quotes"): True},
    ).from_string(
        macro_source("set_classified_tag")
        + macro_source("apply_classified_tags")
        + "\n{% set result = apply_classified_tags(declared_raw_source_tables()) %}"
    )
    try:
        template.render()
    except MacroReturn as returned:
        assert returned.value == [
            ("raw", "amplitude", "events"),
            ("raw", "hubspot", "contacts"),
        ]
    else:
        raise AssertionError("apply_classified_tags returned nothing")
    assert captured == [
        "alter table `raw`.`amplitude`.`events` set tags ('classified' = 'true')",
        "alter table `raw`.`hubspot`.`contacts` set tags ('classified' = 'true')",
    ]


def test_a_declared_raw_table_missing_from_the_catalog_is_skipped_with_a_warning():
    """A table not yet landed stays unclassified and does not fail the hook."""
    logged: list = []
    template = env(
        log=lambda message, info=False: logged.append(message),
        declared=[("raw", "hubspot", "contacts"), ("raw", "hubspot", "gone")],
        existing={("raw", "hubspot", "contacts"): True},
    ).from_string(
        macro_source("existing_classified_candidates")
        + "\n{{ existing_classified_candidates(declared, existing) }}"
    )
    try:
        template.render()
    except MacroReturn as returned:
        result = returned.value
    assert result == [("raw", "hubspot", "contacts")]
    assert any("raw.hubspot.gone" in message for message in logged)
    assert not any("raw.hubspot.contacts" in message for message in logged)


def test_the_hook_checks_every_table_before_writing_any():
    """Both checks run before the first ALTER in the hook body."""
    src = MACROS.read_text()
    main = src[src.index("{% macro apply_source_sensitive_tags") : src.index("{% macro sensitive_tag_scope")]
    first_write = min(
        main.index("set_sensitive_tag(") if "set_sensitive_tag(" in main else len(main),
        main.index("apply_classified_tags") if "apply_classified_tags" in main else len(main),
    )
    assert main.index("assert_sensitive_tag_targets_exist") < first_write
    assert main.index("existing_classified_candidates") < first_write
