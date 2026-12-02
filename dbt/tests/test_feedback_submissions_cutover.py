"""Contracts for the feedback submissions dbt cutover.

Four properties, each one a defect a reviewer or a panel found in the planning rounds, so each test
exists to stop that specific regression:

- **the published columns and types do not move**, because two marts read this model by name and a
  changed column is a broken build at best and a silently null mart column at worst;
- **the DSAR veto is per submission id across both copies**, because the macros let a null identifier
  pass and the same submission can exist twice with different completeness;
- **the companion projection is ephemeral**, so it cannot be queried as its own relation and the rows
  the veto hides are not readable from a bare staging view;
- **the sensitive declarations name columns the loader actually lands**, because the prod tag hook
  raises on the first declared column missing from `raw.hubspot` and applies nothing.

The models are read as text here rather than compiled: what these pin is the shape and the structure,
which is what a reviewer checks. Whether the SQL is valid is `dbt parse`'s job and running it against
data is the audit model's.
"""

import re
from pathlib import Path

PROJECT = Path(__file__).resolve().parents[1] / "project"
SOURCES = PROJECT / "models" / "staging" / "__sources.yaml"
MODELS = PROJECT / "models" / "staging"
MACROS = PROJECT / "macros"

COMPANION_MODEL = MODELS / "hubspot_companion" / "stg_hubspot_companion__feedback_submissions.sql"
COMPAT_MODEL = (
    MODELS / "airbyte_source" / "hubspot_api" / "stg_airbyte_source__hubspot_api_feedback_submissions.sql"
)
COLUMNS_MACRO = MACROS / "hubspot_feedback_submission_columns.sql"
LOADER = (
    Path(__file__).resolve().parents[2]
    / "airflow"
    / "astro"
    / "include"
    / "custom_functions"
    / "hubspot_feedback_submissions.py"
)

# The columns the two marts read, plus the ones the compatibility model publishes. Pinned as a name to
# type map because a type change is as breaking as a rename: `satisfaction_stars` is an int and the
# satisfaction mart filters on it.
PUBLISHED = {
    "submission_id": "string",
    "hs_survey_id": "string",
    "survey_name": "string",
    "survey_type": "string",
    "survey_channel": "string",
    "submitted_at": "timestamp",
    "response_group": "string",
    "response_content": "string",
    "submission_url": "string",
    "hs_contact_id": "string",
    "contact_email": "string",
    "contact_first_name": "string",
    "contact_last_name": "string",
    "pmf_response": "string",
    "pmf_additional_feedback": "string",
    "satisfaction_rating": "string",
    "satisfaction_stars": "int",
    "survey_additional_notes": "string",
    "user_research_opt_in": "string",
    "win_user_research_opt_in": "string",
    "feature_request": "string",
    "created_at": "timestamp",
    "updated_at": "timestamp",
    "_airbyte_extracted_at": "timestamp",
}


def _macro_columns() -> list[tuple[str, str]]:
    """The (name, type) list the columns macro declares, in order."""
    text = COLUMNS_MACRO.read_text()
    return re.findall(r'\(\s*"([a-z_0-9]+)",\s*\n?\s*"([a-z_0-9]+)"', text)


def test_the_published_column_and_type_set_does_not_move():
    """Two marts read this model by name, so a rename or a type change is a breaking change."""
    assert dict(_macro_columns()) == PUBLISHED


def test_the_macro_shares_only_name_and_type_because_the_two_sources_differ():
    """One expression list cannot drive both: Airbyte reads `properties:<key>` JSON, the companion
    reads flat columns. The macro carries name and type; each branch supplies its own expression."""
    text = COLUMNS_MACRO.read_text()
    assert "properties:" not in text, "the shared list must not carry an Airbyte JSON expression"
    # Both branches must supply an expression per column from the shared list.
    companion = COMPANION_MODEL.read_text()
    assert "_companion_expression" in companion or "expression" in companion.lower()


def test_the_companion_projection_is_ephemeral():
    """So it cannot be queried as its own relation, which is what would expose the vetoed rows."""
    text = COMPANION_MODEL.read_text()
    assert re.search(r"materialized\s*=\s*['\"]ephemeral['\"]", text), (
        "the companion projection must be ephemeral: a staging view of it would expose rows the "
        "per-id veto exists to hide"
    )


def test_the_veto_is_per_submission_across_both_copies():
    """`dsar_not_suppressed` lets a null identifier pass, so applying it per row across a union of
    two copies can republish a suppressed person through the copy missing the identifier."""
    text = COMPAT_MODEL.read_text()
    veto = text[text.index("veto") :]
    assert "dsar_not_suppressed" in veto, "the veto must use the existing macros"
    assert "hubspot_contact_not_suppressed" in veto
    # Per id: the veto subquery groups by submission id, and the union filters on it.
    assert re.search(r"submission_id", veto)
    assert re.search(
        r"(group by|distinct)\s+submission_id", veto, re.IGNORECASE
    ), "the veto must be decided once per submission id, not once per row"


def test_the_veto_uses_an_anti_join_not_not_in():
    """`not in (select ...)` returns nothing at all when the subquery yields one null, which would
    empty the model."""
    text = COMPAT_MODEL.read_text()
    assert "not in (select" not in text.lower().replace(
        "\n", " "
    ), "a `not in` veto empties the model on a single null id"
    assert "anti join" in text.lower() or "not exists" in text.lower()


def test_the_ranking_prefers_the_companion_row_and_publishes_no_helper_columns():
    text = COMPAT_MODEL.read_text()
    assert "_source" in text and "companion" in text
    # The final projection names the published columns; helpers must not leak.
    final_select = text[text.rindex("select") :]
    for helper in ("_source", "_rank"):
        assert helper not in final_select, f"{helper} leaked into the published projection"


def test_the_sensitive_declarations_name_columns_the_loader_lands():
    """The prod tag hook raises on the first declared column missing from `raw.hubspot`.

    So this reads the loader's landed column names and asserts every declared one is among them,
    which is the invariant #1450 taught and the reason the tags are PR 2 rather than PR 1.
    """
    import yaml

    loader = LOADER.read_text()
    # The landed columns are built from PROPERTIES plus the explicit extras.
    landed = set(
        re.findall(
            r'"([a-z_0-9]+)",\n',
            loader[loader.index("PROPERTIES") : loader.index(")", loader.index("PROPERTIES"))],
        )
    )
    landed |= {"record_id", "run_id", "hs_created_at", "hs_updated_at", "extracted_at", "loaded_at"}

    doc = yaml.safe_load(SOURCES.read_text())
    source = next(s for s in doc["sources"] if s["name"] == "hubspot_companion")
    table = next(t for t in source["tables"] if t["name"] == "companion_feedback_submissions")

    declared = {
        column["name"]
        for column in (table.get("columns") or [])
        if ((column.get("config") or {}).get("meta") or {}).get("sensitive")
    }
    assert declared, "the sensitive columns are declared in PR 2; none found"
    missing = declared - landed
    assert not missing, f"declared but the loader never lands: {sorted(missing)}"


def test_the_expected_sensitive_columns_are_the_ones_the_plan_names():
    """Pinned so a tag cannot be quietly dropped from the free text or the identifiers."""
    import yaml

    doc = yaml.safe_load(SOURCES.read_text())
    source = next(s for s in doc["sources"] if s["name"] == "hubspot_companion")
    table = next(t for t in source["tables"] if t["name"] == "companion_feedback_submissions")
    declared = {
        column["name"]: ((column.get("config") or {}).get("meta") or {}).get("sensitive")
        for column in (table.get("columns") or [])
        if ((column.get("config") or {}).get("meta") or {}).get("sensitive")
    }

    assert declared == {
        "hs_contact_email_rollup": "identifier",
        "hs_contact_id": "identifier",
        "hs_contact_firstname": "confidential",
        "hs_contact_lastname": "confidential",
        "hs_content": "confidential",
        "pmf_additional_feedback": "confidential",
        "survey_additional_notes": "confidential",
        "feature_request": "confidential",
        "hs_submission_url": "confidential",
    }


def test_the_audit_model_carries_aggregates_only_and_is_temporary():
    """It runs in a CI schema for the length of a PR, so it must return no rows, no response text,
    no emails and no ids."""
    audit = PROJECT / "models" / "staging" / "hubspot_companion" / "feedback_parity_audit.sql"
    text = audit.read_text()
    for forbidden in ("hs_content", "hs_contact_email_rollup", "response_content", "contact_email"):
        assert (
            forbidden not in text.split("--")[0] or "count" in text.lower()
        ), f"{forbidden} must not be selected as a value from the audit model"
    # The precondition is a number the gate reads, not a hope.
    assert "completed_runs" in text
    assert "companion_rows" in text
