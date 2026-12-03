"""Contracts for the feedback submissions cutover: the DSAR veto and the sensitive declarations.

Two failures worth a test here. A veto that filters each copy in isolation republishes a suppressed
person through the copy missing the identifier. A declaration that runs ahead of the loader stops the
whole prod build. The SQL's validity is `dbt parse`'s job, and the parity check was the audit model's.
"""

import importlib.util
import re
import sys
from pathlib import Path

import yaml

PROJECT = Path(__file__).resolve().parents[1] / "project"
SOURCES = PROJECT / "models" / "staging" / "__sources.yaml"
COMPAT = (
    PROJECT
    / "models"
    / "staging"
    / "airbyte_source"
    / "hubspot_api"
    / "stg_airbyte_source__hubspot_api_feedback_submissions.sql"
)
COMPAT_YAML = (
    PROJECT / "models" / "staging" / "airbyte_source" / "hubspot_api" / "stg_airbyte_source__hubspot_api.yaml"
)
LOADER = (
    Path(__file__).resolve().parents[2]
    / "airflow"
    / "astro"
    / "include"
    / "custom_functions"
    / "hubspot_feedback_submissions.py"
)

# The columns that must be classified on the relation users query, with their level.
EXPECTED_TAGS = {
    "contact_email": "identifier",
    "hs_contact_id": "identifier",
    "contact_first_name": "confidential",
    "contact_last_name": "confidential",
    "response_content": "confidential",
    "submission_url": "confidential",
    "pmf_additional_feedback": "confidential",
    "survey_additional_notes": "confidential",
    "feature_request": "confidential",
}


def _load_loader():
    """The loader module, imported so `LANDING_COLUMNS` is evaluated rather than regexed."""
    astro = str(LOADER.parents[2])
    if astro not in sys.path:
        sys.path.insert(0, astro)
    spec = importlib.util.spec_from_file_location("hubspot_feedback_submissions", LOADER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_veto_is_per_submission_id_and_never_not_in():
    """A per-row filter leaks through the copy with the missing identifier.

    `not in` returns no rows at all on a single null id, which would empty the model silently.
    """
    sql = COMPAT.read_text()
    veto = sql[sql.index("vetoed as (") : sql.index("kept as (")]

    assert (
        "group by submission_id" in veto.lower()
    ), "the veto must be decided once per submission id, not once per row"
    assert "left anti join vetoed" in sql
    assert "not in (select" not in sql.lower()
    # The three macros are what define "suppressed"; the veto must use them, not re-implement them.
    assert "dsar_not_suppressed" in veto
    assert "hubspot_contact_not_suppressed" in veto


def test_the_companion_projection_is_ephemeral():
    """It projects both copies before the veto, so a view would expose the rows the veto hides."""
    projection = (
        PROJECT
        / "models"
        / "staging"
        / "hubspot_companion"
        / "stg_hubspot_companion__feedback_submissions.sql"
    )
    assert re.search(r'materialized\s*=\s*["\']ephemeral["\']', projection.read_text())


def test_exactly_the_expected_columns_are_tagged_on_the_published_model():
    """Exact set, so a dropped or added classification is a failure rather than a silent pass."""
    doc = yaml.safe_load(COMPAT_YAML.read_text())
    model = next(
        m for m in doc["models"] if m["name"] == "stg_airbyte_source__hubspot_api_feedback_submissions"
    )
    tagged = {
        column["name"]: column["databricks_tags"]["sensitive"]
        for column in model["columns"]
        if column.get("databricks_tags", {}).get("sensitive")
    }

    assert tagged == EXPECTED_TAGS


def test_every_declared_sensitive_column_is_one_the_loader_lands():
    """The prod tag hook raises on the first declared column missing from `raw.hubspot`.

    Derived from the loader rather than a list, so the check cannot drift from what it lands.
    """
    landed = {name for name, _type in _load_loader().LANDING_COLUMNS}

    doc = yaml.safe_load(SOURCES.read_text())
    source = next(s for s in doc["sources"] if s["name"] == "hubspot_companion")
    table = next(t for t in source["tables"] if t["name"] == "companion_feedback_submissions")
    declared = {
        column["name"]
        for column in (table.get("columns") or [])
        if ((column.get("config") or {}).get("meta") or {}).get("sensitive")
    }

    assert declared, "the tag half of the cutover is missing"
    missing = declared - landed
    assert not missing, f"declared but the loader never lands: {sorted(missing)}"


def test_a_missing_landing_table_fails_in_prod_but_not_in_dev():
    """A silent empty set in prod hides an outage; in dev it is a setup gap.

    The discriminator is the landing var: its `raw.hubspot` default is where prod lands and where
    CI reads, and a dev run overrides it.
    """
    guard = (PROJECT / "macros" / "hubspot_companion_landing.sql").read_text()

    assert 'var("hubspot_companion_landing_schema", "raw.hubspot") == "raw.hubspot"' in guard
    for model in (
        PROJECT
        / "models"
        / "staging"
        / "hubspot_companion"
        / "stg_hubspot_companion__feedback_submissions.sql",
        PROJECT / "models" / "staging" / "hubspot_companion" / "stg_hubspot_companion__office_holders.sql",
    ):
        text = model.read_text()
        assert "companion_landing_must_exist()" in text, f"{model.name} must use the shared guard"
        assert "raise_compiler_error" in text, f"{model.name} must raise in prod, not emit an empty set"
        # The raise must be behind `execute`, or parse and the pytest suites break.
        assert "not landed and execute" in text
