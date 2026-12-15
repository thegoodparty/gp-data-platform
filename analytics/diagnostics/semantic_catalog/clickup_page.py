"""Render the ClickUp semantic-layer reference page.

Part 1 (static): the SOP, passed in from the repo template.
Part 2 (dynamic): the per-metric catalog, generated from records + git lifecycle,
inside CATALOG_BEGIN/CATALOG_END so any out-of-band page context is preserved.
Part 3 (static, optional): a footer rendered after the catalog, passed in from
the repo template.
"""

from __future__ import annotations

from semantic_catalog.lifecycle import Lifecycle
from semantic_catalog.records import MetricRecord, status_cell

CATALOG_BEGIN = "<!-- catalog:begin -->"
CATALOG_END = "<!-- catalog:end -->"


def _cell(text: str | None) -> str:
    # Escape pipes so a filter/definition never breaks the table.
    return (text or "").replace("|", "\\|")


def _lifecycle_cell(lc: Lifecycle | None) -> str:
    if lc is None:
        return " | "
    created = f"{lc.created or ''}" + (f" (#{lc.created_pr})" if lc.created_pr else "")
    updated = f"{lc.last_updated or ''}" + (f" (#{lc.last_updated_pr})" if lc.last_updated_pr else "")
    return f"{created} | {updated}"


def _catalog(records: list[MetricRecord], lifecycles: dict[str, Lifecycle]) -> str:
    header = (
        "| Metric | Definition | Type | Source | Owner | Status | Created | Last updated | Detail |\n"
        "|---|---|---|---|---|---|---|---|---|"
    )
    rows = [header]
    for rec in records:
        lc = lifecycles.get(rec.yaml_file)
        detail = f"[{_cell(rec.detail_doc)}]({_cell(rec.detail_doc)})" if rec.detail_doc else ""
        rows.append(
            f"| {_cell(rec.label)} | {_cell(rec.definition)} | {rec.metric_type} | {_cell(rec.source)} "
            f"| {_cell(rec.owner or '')} | {_cell(status_cell(rec))} | {_lifecycle_cell(lc)} | {detail} |"
        )
    return f"{CATALOG_BEGIN}\n" + "\n".join(rows) + f"\n{CATALOG_END}"


def render_page(
    records: list[MetricRecord],
    lifecycles: dict[str, Lifecycle],
    sop_md: str,
    footer_md: str = "",
) -> str:
    parts = [
        "# Semantic layer reference",
        "",
        sop_md,
        "",
        "## Metric catalog",
        "",
        _catalog(records, lifecycles),
    ]
    if footer_md:
        parts += ["", footer_md]
    return "\n".join(parts) + "\n"
