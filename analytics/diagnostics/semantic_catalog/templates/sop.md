This page is the single source of truth for GoodParty's governed business
metrics, the numbers we hold ourselves to (Win and Serve activation, win rate,
cumulative wins, and more). Each metric is defined once in code. Nothing here is
hand-edited: the page is generated from the code definitions
(`semantic_catalog.cli --emit-clickup`) and republished after a change.

## Who approves a change

A change to a governed Win or Serve metric needs one designated Product or
Analytics approver. That check runs in omni, not here: omni keeps a copy of this
repo's Win and Serve `sem_*.yml` files and refreshes it every Monday and
Thursday. When a refresh carries a changed metric, omni's **Analytics Approval**
check holds that refresh until an approver signs off on it, and tags the
approvers once in #data-alignment. The same check blocks any omni pull request
that changes an event a governed metric counts (`anchored_on`).

So approval of a definition change here comes **after** it merges in this repo,
and the change is live in the warehouse from that merge. Approval before merge
applies to the product events, where most breaks start.

Not covered by that check: the civics metrics (`sem_civics__candidacy_stage.yml`,
which omni does not copy), and any change upstream of a `sem_*.yml`, such as how
a mart column is computed.

## What a metric definition is made of

A metric is three layers. Keeping them apart means a change to which people get
counted can be told apart from a wording fix.

| Layer | What it says | Who owns it | Where it lives |
|---|---|---|---|
| The rule | What we mean, in words a non-engineer can rule on | Product | `config.meta.business_rule` |
| The implementation | Which raw events satisfy the rule | Product analytics | `config.meta.anchored_on` |
| The build | Source table, measure, aggregation, type, filter | Data | the metric's own fields |

The rule is a structured field, not a paragraph, because prose cannot be
checked mechanically. It is authored under `config.meta.business_rule`
with three keys: `counts` (one sentence on who is included), `excludes` (a list
of what deliberately does not count), and `known_gaps` (a list of what we accept
we cannot measure yet).

**The test for whether a line belongs in the rule: it names no event, no surface
and no table.** Product can say "outreach that leaves the product
counts". They cannot be asked which of three moments sharing one event name is
the send, and they should not have to be. A rule that names an event is rejected
at parse time.

The prose `description` is none of the three layers. It documents them, for a
reader.

## How the semantic layer is updated

Governed metric definitions are authored in one place: the dbt semantic YAML
(`dbt/project/models/**/sem_*.yml`). Nothing on this page is edited by hand.

To change a definition:

1. Edit the metric in its `sem_*.yml`. The governance block (`owner`,
   `detail_doc`, `retired` if deprecating) lives in `config.meta` alongside the
   rule and the anchor.
2. Regenerate the catalog in the same pull request: from `analytics/`, run
   `uv run python -m semantic_catalog.cli --write`. CI fails the pull request if
   the generated `canonical_metrics.md` region is stale.
3. Merge through normal review. At omni's next refresh, a designated approver
   signs off on the change there.

## When the product and a metric drift apart

A metric names raw events, and the product keeps changing which events fire, so
the two drift apart. There are three ways it happens, and each has a different
owner. Name which one you are in before changing anything, because that decides
who decides.

| Drift | What happened | Who decides | What changes |
|---|---|---|---|
| **A. The meaning changed** | Product rules that the metric should count something different | Product, first | `business_rule`, then `anchored_on` re-derived to match it |
| **B. The product moved, the meaning did not** | An event was renamed, a surface was rebuilt, or an event stopped firing and a successor took over | Product analytics | `anchored_on`, plus any model that names the event directly |
| **C. The product changed what could be counted** | A new surface or property would widen or narrow what a leg counts, in a way the rule does not mention | Product, before any pull request | Nothing until they rule. Then it proceeds as A (change the rule) or B (change the implementation so the rule still holds) |

These are the cases omni's alignment monitor raises (`anchor_alignment.py`). Its
case 2, the declaration is behind the product, is drift B. Its case 3, the two
disagree on scope, is drift C. Its case 1, omni's registry is behind the
declaration, is the last step of A and B rather than a drift of its own.

**One change can hold two drifts.** A rename (B) can carry a property change that
quietly lets a new group in (C). Settle the C half first. The B half proceeds
alongside only where it does not depend on the ruling.

**For drift B, keep the old leg.** History before the change lives only under the
old event, and a leg cannot be limited to a date range, so replacing the leg
deletes that history from the metric.

### Steps, for any drift

1. **Name the drift.** For A or C, get Product's ruling in writing
   first. Nobody decides what a metric means by choosing which events to count.
2. **Read the gotchas books before planning:** omni's
   `packages/runbooks/books/analytics-governance-gotchas.md`, and both of this
   repo's product books: `.claude/skills/win-analytics-knowledge/references/gotchas.md`
   and `.claude/skills/serve-analytics-knowledge/references/gotchas.md`. The outreach
   events are shared across products, so a trap recorded under one applies to the
   other: read both, whichever product the metric is for. Every row is a trap that
   has already produced a confident wrong answer.
3. **Pin the dates from the warehouse**, not from a ticket: when the product
   change reached prod, when the old event last fired, when the new one first
   fired.
4. **Prove removal before retiring a leg.** `era: historical` needs the commit or
   pull request that removed the old event from the code. An event going quiet is
   not proof.
5. **Find every reader, more than one way:** the literal event name in both
   repos, the macros that compile `anchored_on`, any model that
   de-duplicates or branches on the event's properties, and any test that
   asserts something about the metric (such as "every activated user has a
   campaign"), which encodes the old definition as surely as a literal does.
   One search that finds nothing is not evidence.
6. **Compare the old and new events' properties, in code and in data.** Every
   `excluding` qualifier must still exclude exactly what it did, and every key a
   model de-duplicates on must still exist. A property change that admits or
   drops a group the rule does not name is drift C: stop and take it to
   Product. So is a new property that separates groups the old event
   could not tell apart, such as Win against Serve: carrying on counting both is
   the status quo, but it is now a choice, and it is theirs.
7. **Measure the gap** since the change: who is missing from the metric today.
8. **Ship in this order:**
   1. A preparation pull request that touches no `sem_*.yml`: the models and
      tests that name the event directly, and any fix the new leg needs in order
      to count correctly. Run the changed models before and after against
      production data and explain every row that moves. Merge it first.
   2. The `sem_*.yml` pull request: the new leg, the old leg kept with
      `era: historical` and its date, the pin tests updated, the metric's new
      value in the body, and the catalog regenerated.
   3. Mart documentation (`m_*.yaml`) in its own small pull request, because an
      edit there rebuilds a large part of the project in CI.
   4. The omni pull request that brings the monitoring registry in line
      (`monitored_events.yaml`, the fixture copy of the `sem_*.yml` file, and the
      anchors for the new names). omni's alignment monitor only checks questions
      that point at a governed metric, so a question that names the old event
      without pointing at the metric goes stale silently. Search the registry for
      every old name, not just the questions the monitor flagged. A ruling that
      changes the definition also falsifies any note there that says a channel is
      excluded by definition; rewrite it in the same pull request.
9. **Verify after merge:** omni's next refresh pull request asked for approval,
   the metric's prod value matches the value stated in the pull request, and
   omni's monitor no longer flags the old event. Anything predicted while
   planning, such as "no step at the cutover", is measured here, not assumed.
   Check when each table last rebuilt before reading its value: a mart can rebuild
   before a model it reads, and then it still shows the old number.
10. **Update the docs that describe the metric** in the same ticket.

The procedure for an agent working a drift, with the queries and commands, is in
omni's `triage-instrumentation-gaps` skill (Queue C). It follows this section and
restates none of it.
