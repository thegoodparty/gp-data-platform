from pathlib import Path

import pytest
from semantic_catalog.parser import parse_semantic_file

FIXTURE_DIR = Path(__file__).parent / "fixtures" / "semantic_catalog"
FIXTURE = FIXTURE_DIR / "sem_fixture__users_demo.yml"


def _by_name(records):
    return {r.name: r for r in records}


def test_parses_metric_with_governance_meta():
    recs = _by_name(parse_semantic_file(FIXTURE))
    m = recs["activated_users"]
    assert m.kind == "metric"
    assert m.label == "Activated Users"
    assert m.definition.startswith("Count of users who have sent")
    assert m.metric_type == "simple"
    assert m.source == "ref('users_demo_base')"
    assert m.owner == "semantic-layer-business"
    assert m.detail_doc == "engagement.md"
    assert m.retired is None
    assert m.filter is not None
    assert "is_activated" in m.dimensions


def test_pending_metric_has_no_owner_or_detail_doc():
    m = _by_name(parse_semantic_file(FIXTURE))["demo_users"]
    assert m.owner is None
    assert m.detail_doc is None


def test_parses_exposure_as_record():
    e = _by_name(parse_semantic_file(FIXTURE))["demo_external_retention"]
    assert e.kind == "exposure"
    assert e.source == "https://example.amplitude.com/chart/abc123"
    assert e.definition == "Share of activated users returning in week one."


def test_a_rule_that_names_a_declared_event_fails_the_parse(tmp_path):
    # The layers only stay separable if the rule stays out of the
    # implementation. A rule naming an event means the business group is being
    # asked to rule on instrumentation, and the two halves can no longer go
    # stale for different reasons.
    path = tmp_path / "sem_stray__leaky.yml"
    path.write_text(
        "metrics:\n"
        "  - name: leaky\n"
        "    description: A metric whose rule reaches into layer 2.\n"
        "    config:\n"
        "      meta:\n"
        "        business_rule:\n"
        "          counts: A user counts on Voter Outreach - Campaign Completed.\n"
        "        anchored_on:\n"
        "          - event: Voter Outreach - Campaign Completed\n"
    )
    with pytest.raises(ValueError, match="Voter Outreach - Campaign Completed"):
        parse_semantic_file(path)


def test_the_parser_carries_both_sealed_layers(tmp_path):
    path = tmp_path / "sem_stray__layered.yml"
    path.write_text(
        "metrics:\n"
        "  - name: layered\n"
        "    description: prose\n"
        "    type_params:\n"
        "      measure: user_count\n"
        "    config:\n"
        "      meta:\n"
        "        business_rule:\n"
        "          counts: A user counts once they have come back.\n"
        "        anchored_on:\n"
        "          - event: Viewed\n"
        "            path: /dashboard\n"
    )
    rec = parse_semantic_file(path)[0]
    assert rec.business_rule.startswith("counts: A user counts once they have come back.")
    assert rec.anchored_on == "event=Viewed path=/dashboard"
    assert rec.measure == "user_count"
