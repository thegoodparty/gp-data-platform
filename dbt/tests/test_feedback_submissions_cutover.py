"""Every sensitive column declared for the feedback table must be one the loader lands.

The prod tag hook raises on the first declared column missing from `raw.hubspot` and applies nothing,
so a declaration that runs ahead of the loader stops the whole build. That is the one failure worth a
test here: the models' shape is `dbt parse`'s job, and whether the cutover is correct is the audit
model's.
"""

import importlib.util
import re
import sys
from pathlib import Path

import yaml

PROJECT = Path(__file__).resolve().parents[1] / "project"
SOURCES = PROJECT / "models" / "staging" / "__sources.yaml"
LOADER = (
    Path(__file__).resolve().parents[2]
    / "airflow"
    / "astro"
    / "include"
    / "custom_functions"
    / "hubspot_feedback_submissions.py"
)


def _load_loader():
    """The loader module, imported rather than parsed: `LANDING_COLUMNS` is built from `PROPERTIES`
    plus explicit extras, so reading the source text would miss whichever half it was not written for.
    """
    # The module imports `include.*`, so its package root has to be on the path.
    astro = str(LOADER.parents[2])
    if astro not in sys.path:
        sys.path.insert(0, astro)
    spec = importlib.util.spec_from_file_location("hubspot_feedback_submissions", LOADER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_every_declared_sensitive_column_is_one_the_loader_lands():
    landed = {name for name, _type in _load_loader().LANDING_COLUMNS}

    doc = yaml.safe_load(SOURCES.read_text())
    source = next(s for s in doc["sources"] if s["name"] == "hubspot_companion")
    table = next(t for t in source["tables"] if t["name"] == "companion_feedback_submissions")
    declared = {
        column["name"]
        for column in (table.get("columns") or [])
        if ((column.get("config") or {}).get("meta") or {}).get("sensitive")
    }

    assert declared, "no sensitive declarations found; the tag half of the cutover is missing"
    missing = declared - landed
    assert not missing, (
        f"declared but the loader never lands: {sorted(missing)}. The prod hook raises on the first "
        f"of these and applies no tags at all."
    )

    # And the tags reach the staging idempotence, which is where they are usually forgotten.
    staging = (
        PROJECT
        / "models"
        / "staging"
        / "hubspot_companion"
        / "stg_hubspot_companion__feedback_submissions.sql"
    )
    assert re.search(r'materialized\s*=\s*["\']ephemeral["\']', staging.read_text()), (
        "an ephemeral model cannot carry tags, so the declarations must sit on the compatibility "
        "model's columns instead"
    )
