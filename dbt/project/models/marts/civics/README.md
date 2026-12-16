# Civics Mart

GoodParty's canonical political/civics data — candidates, candidacies, elections, and results.

All models materialize as tables in the `mart_civics` schema.

## Models

| Model | Grain | Description |
|---|---|---|
| `users` | user_id | GP application users with aggregate campaign and organization counts |
| `campaigns` | campaign_version_id | GP campaigns with historical version tracking |
| `campaigns_missing_upstream_race` | campaign_id | Latest-version campaigns on races BallotReady no longer returns, with a live same-position same-stage replacement where one exists |
| `organizations` | organization_slug | Links users to Win campaigns or Serve elected offices |
| `candidacy` | gp_candidacy_id | Candidacies from HubSpot archive (2025) and BallotReady (2026+) |
| `candidate` | gp_candidate_id | Unique persons; on 2026+ rows the id is the person id (`gp_person_id` alias) |
| `candidacy_stage` | gp_candidacy_stage_id | Per-stage election results (primary, general, runoff) |
| `election` | gp_election_id | Full election cycles with pivoted stage dates |
| `positions` | br_position_database_id | Every BallotReady position (office) with L2 district match and ICP flags |
| `election_stage` | gp_election_stage_id | Individual election stages with vendor IDs |
| `elected_officials` | gp_elected_official_id | Person-grain merge of BR + TS + gp-api elected officials |
| `elected_official_terms` | gp_elected_official_term_id | Term-grain BR fact table with TS provenance and gp-api bridge |

## Key Concepts

- **Post-ER ids** (`gp_candidate_id`, `gp_candidacy_id`, `gp_election_stage_id`) are cluster-derived: each is the salted hash of its entity-resolution cluster's earliest member (by source-native `first_seen_at`), shared by all co-members; records outside any cluster mint from themselves. `gp_candidate_id` equals `gp_person_id` on 2026+ rows (2025 archive rows keep HubSpot-derived ids). See the id derivation section in `dbt/project/CLAUDE.md`.
- **Candidate** = a person. **Candidacy** = a person running for a specific office in a specific year.
- A candidate can have many candidacies. A candidacy belongs to exactly one election.
- **Candidacy Stage** = results for one candidacy in one election phase (primary, general, etc.)
- **Election** vs **Election Stage**: an election encompasses all stages; election_stage is one phase.
- **Elected Official** vs **Candidate**: an EO holds office (sourced from BR's OfficeHolder feed); a Candidate ran for office (sourced from BR + HubSpot). They have different IDs and may not 1:1 correspond.
- **Elected Official** = a person; **Elected Official Term** = one term they served. A person can have many terms.

## Which Table Do I Need?

```
What are you looking for?
+-- A person's info (name, email, state)        --> candidate
+-- What office they ran for, election dates     --> candidacy
+-- Did they win or lose? Vote counts?           --> candidacy_stage
+-- Election details (office, district, dates)   --> election / election_stage
+-- An office/position and its ICP eligibility    --> positions
+-- Officeholder (current/past)                  --> elected_officials
+-- A specific term served                       --> elected_official_terms
+-- GP app user data (signup, Win/Serve status)  --> users
+-- GP campaign data (verified, pledged, pro)    --> campaigns
+-- Is the office in our target market (ICP)?    --> candidacy.is_win_icp / elected_official_terms.is_win_icp
+-- Win/Serve product linkage                    --> organizations
```

## Joining Models

### Candidacy with candidate details and election results

```sql
select
    cy.gp_candidacy_id,
    c.full_name,
    cy.candidate_office,
    cy.candidacy_result,
    cs.election_result,
    cs.votes_received,
    es.stage_type,
    es.election_date
from mart_civics.candidacy cy
inner join mart_civics.candidate c
    on cy.gp_candidate_id = c.gp_candidate_id
left join mart_civics.candidacy_stage cs
    on cy.gp_candidacy_id = cs.gp_candidacy_id
left join mart_civics.election_stage es
    on cs.gp_election_stage_id = es.gp_election_stage_id
```

### Link candidacy to GP product campaign

```sql
select
    cy.gp_candidacy_id,
    cy.product_campaign_id,
    cam.campaign_office,
    cam.user_email,
    cam.is_verified
from mart_civics.candidacy cy
inner join mart_civics.campaigns cam
    on cy.product_campaign_id = cam.campaign_id
    and cam.is_latest_version
```

### Officeholder with terms (current and past)

```sql
select
    eo.full_name,
    eo.gp_api_user_id,
    t.candidate_office,
    t.term_start_date,
    t.term_end_date
from mart_civics.elected_officials eo
inner join mart_civics.elected_official_terms t
    on eo.gp_elected_official_id = t.gp_elected_official_id
where (t.term_start_date is null or t.term_start_date <= current_date)
  and (t.term_end_date is null or t.term_end_date >= current_date)
```
