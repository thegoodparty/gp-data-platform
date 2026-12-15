"""Immutable record types for the semantic-layer catalog generator.

One MetricRecord per governed concept — a dbt metric or an exposure. The
generator's renderers consume these; nothing downstream re-reads YAML.

A metric definition is three layers, and the record carries each separately:

  rule           what we mean, in words a non-engineer can rule on
                 (`config.meta.business_rule`).
  implementation which raw events satisfy the rule (`anchored_on`). omni reads
                 this to decide which events need a designated approver.
  build          source table, measure, aggregation, type, filter.

`definition` — the prose description — is none of the three. It documents them.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class MetricRecord:
    name: str
    label: str
    definition: str
    metric_type: str
    source: str
    dimensions: tuple[str, ...]
    filter: str | None
    owner: str | None
    detail_doc: str | None
    retired: str | None
    yaml_file: str
    kind: str  # "metric" | "exposure"
    # Canonical one-line renderings of the rule and the implementation, so two
    # authorings that mean the same thing compare equal.
    business_rule: str | None = None
    anchored_on: str | None = None
    measure: str | None = None


def status_cell(rec: MetricRecord) -> str:
    """The Status column, rendered identically for every projection."""
    return f"retired {rec.retired}" if rec.retired else "active"
