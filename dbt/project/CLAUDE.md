## Workflow

Use the `gh` cli to make pull-requests and interact with GitHub.

- We use the dbt *cloud* cli, not the dbt-core cli.
- You do not need to specify `--defer` or the location of a state file in dbt cloud.
- Do not invoke dbt via `uv`. dbt cloud cli is installed at the system level.
- Each pre-commit hook runs in its own environment via `uv run`, so plain
  `git commit` works from the `dbt/` directory without any venv wrapper:
  `cd dbt && git commit ...`
- When adding or modifying models and/or tests, run `dbt build` on the modified
objects to ensure they build as expected.
- **Rebuild stale dev copies locally before trusting a before/after comparison.**
Deferral only applies to models *absent* from your dev schema; anything you built
in an earlier session is reused silently, however stale. A weeks-old copy of an
upstream mart in your dev schema masquerades as production and manufactures
regressions that do not exist. Find the shadows and rebuild them:

    ```sql
    -- dbt ls --select "+my_model" --resource-type model --output name
    select table_name, last_altered
    from goodparty_data_catalog.information_schema.tables
    where table_schema = '{{ target.schema }}' and table_name in (<those names>)
    order by last_altered
    ```

    Then `dbt run --select "<the stale ones>"`. Rebuilding fixes the dev schema for
every later run, so prefer it over masking the staleness per-invocation.
- **Rebuild downstream models before trusting a referential test.** A dependent
mart still materialized against the *previous* version of a model you changed
will fail its relationship test for that reason alone, as will a stale dev copy
of the model *holding* the foreign key. Select the dependents too, which is what
CI's `state:modified+` does.
- **Do not use the `+` (upstream) selector prefix during development.** dbt Cloud
automatically defers to production artifacts, so unmodified upstream models do
not need to be rebuilt. Using `+model_name` pulls the entire upstream DAG
(potentially hundreds of models) into the build, which is slow and unnecessary.
Instead, list only the models you modified:
    - Bad: `dbt build --select "+my_model"`
    - Good: `dbt build --select "my_model1 my_model2"`

When building multiple models, use quotes around the models in the `--select` argument:
    - Bad: `dbt build --select my_model1 my_model2`
    - Good: `dbt build --select "my_model1 my_model2"`

## Branch and PR Conventions

- **Always branch from the latest `origin/main`.** Run `git fetch origin main` and
fast-forward before creating a branch. Local `main` goes stale quickly, and a dev
build on a stale base is compared against a *current* production relation, so
missing upstream work reads as a huge regression in your own diff. Verify with
`git rev-list --count HEAD..origin/main` (expect `0`) before trusting any
before/after row count.
- **Branch names:** `{data|eng}-<number>/short-slug` (lowercase prefix, slash separator, kebab-case slug), e.g. `data-2690/usage-archetypes` or `eng-11577/drop-superseded-br-races`. The prefix and number are the ClickUp ticket's own: `data` for a `DATA-` ticket, `eng` for an `ENG-` ticket.
- **PR titles:** `[{DATA|ENG}-<number>] Short title` (uppercase prefix, square brackets).
- **Keep the ticket number out of the codebase.** The ClickUp ticket (`DATA-<number>` or `ENG-<number>`) belongs in the branch name and PR title only — never in committed code: not in model SQL, YAML, tests, macros, or code comments/descriptions. Describe the behavior or a short rationale instead (e.g. "a known follow-up"), not the ticket id. (PR descriptions/commit messages may link the ticket; the rule is about the code itself.)
- **Semantic-layer mechanics PRs open as drafts.** When you change the layer's machinery rather than a metric — the seals, the sidecar schema, review routing, the catalog generator — open the PR as a draft **while it touches a governed `sem_*.yml`**. `semantic-layer-thread.yml` is gated on `draft == false`, so a draft posts no thread anchor and pings no review group. Judge this by the files, not by whether a metric moved: a PR touching no `sem_*.yml` cannot post at all, so open that one ready for review, because the delegate reviewer refuses to review a draft and leaving it in draft only strands it. The notification channel exists to say that a metric changed; a mechanics PR posting there teaches people the channel is noise, and then they miss the post that matters. On merge the summary is skipped automatically only when no metric's record moved at all, which is a narrower case than it sounds: anything that re-stamps or reformats a definition still moves the record. So for a migration of that kind, label the PR `governance:mechanics` and its summary goes to the owner instead of the channel. The label is what does most of the work here; the automatic skip is the cheap half.
- **Commits:** Run `git commit` from the `dbt/` directory. Pre-commit hooks invoke `uv run` automatically to find their dependencies.
- **Do not use real people's names** in PR descriptions, commit messages, code comments, model descriptions, or any other written artifact in this repo. This targets *internal individuals* — colleagues, employees, staff, reviewers. Refer to roles or teams instead (e.g. "the analytics owner", "the data team", "an analyst"). If a generic illustrative example genuinely needs named actors, use Alice, Bob, Charlie, etc. **Exception:** public candidate and officeholder names that are the subject of the civic election data (a matter of public record) may be used where naming the specific candidacy is necessary — e.g. citing the exact candidacies a data fix corrects.

**IMPORTANT** - When working on dbt models, inspect existing sources/models in
Databricks, as well as models that you have added and modified after creating
them. Do so by running `dbt show` for custom queries or the `inspect_data`
utility macro, which includes:

  - Relation name and type
  - Total row count
  - Column details table (name, data type, non-null count, % populated)
  - Sample data rows


## Helpful Commands

```
# dbt (must be run from in dbt/project/ directory)
dbt run                               # Run transformations
dbt test                              # Data quality tests
dbt build                             # Run + test
dbt show                              # Query the data in databricks

# Inpect models/sources:
dbt show --inline "select distinct candidate_office from {{ ref('int__civics_candidacy_ballotready') }} order by candidate_office" --limit 50
```

## Code Conventions

- Job logs are sources in ingest schemas, never models, and never written into a
  schema dbt builds into. Derive current state from them in a model (latest event
  per key, or an anti-join against terminal events). See `README.md`.
- Keep comments brief and explain *why*, not *what*. The SQL already says what
  it does; a comment should capture non-obvious rationale, business rules, or
  data caveats. Skip long headers, background, and ticket references.
- Don't override materializations or add tags in a top-level `{{ config() }}`
  block unless it's clearly necessary and a deliberate exception to the
  directory-level config in `dbt_project.yml`. Materialization and tags default
  from `dbt_project.yml`; a per-model override should be the rare, justified case
  (e.g. a large table that needs incremental, or a thin view over a big table).
- Most dbt tests do *not* need a `config.where: some_column_is_not_null`. For
  instance, accepted_values tests will work fine with nulls without this
  config.
- For boolean columns, use the boolean value explicitly. Don't do a comparison.
    - Good: `where is_valid and not is_expired`
    - Bad: `where is_valid = 'true' and is_expired = 'false'`
- Databricks column references are case insensitive, so you don't need to
  include backticks for mixed-case column names
- All column renaming and casting should happen once, in the staging layer. If
  we're casting and renaming columns in intermeidate and mart models, that's a
  code smell. Identify and suggest refactoring when you notice this.
- When using `NOT IN` with a subquery, always add `IS NOT NULL` on the
  subquery column. `NOT IN` silently drops all rows if any value in the
  subquery is NULL (the entire expression evaluates to UNKNOWN).
    - Good: `where main.id not in (select id from other_table where id is not null)`
    - Bad: `where main.id not in (select id from other_table)`
- Utilize Databrick's support for lateral column references to reduce the number
  of chained CTEs by referencing a modified column lower in the same select
  block
- Avoid subqueries in favor of CTEs. This covers a nested `SELECT` in the `FROM`
  clause, not just scalar and `IN` subqueries: name it as a CTE and select from
  it, so each step is readable and referenceable on its own.
    - Bad: `select ... from (select ... group by 1, 2) as aggregated`
    - Good: `with aggregated as (select ... group by 1, 2) select ... from aggregated`
- Prefer to keep join blocks flat with minimal transformations in the join
  condition by moving the needed transformation up to the SELECT clause
- **Wrap generic test arguments under `arguments:`.** Top-level args on a
  generic test (`relationships`, `accepted_values`, `dbt_utils.*`,
  `dbt_expectations.*`, etc.) are deprecated.
    - Good:
      ```yaml
      - dbt_utils.unique_combination_of_columns:
          arguments:
            combination_of_columns: [a, b]
      ```
    - Bad (deprecated):
      ```yaml
      - dbt_utils.unique_combination_of_columns:
          combination_of_columns: [a, b]
      ```
- **Custom config keys live under `config.meta`, not top-level `config`.**
  dbt's canonical config keys (`tags`, `materialized`, `unique_key`,
  `on_schema_change`, `meta`, etc.) stay at the top level of `config:`. Any
  other key (env-var-driven secrets, per-model settings, ownership tags) goes
  inside `meta:`.
    - Good:
      ```yaml
      config:
        tags: ["monthly"]
        meta:
          dbt_environment: "{{ env_var('DBT_ENVIRONMENT') }}"
          owner: "Data Engineering Team"
      ```
    - Bad (deprecated):
      ```yaml
      config:
        tags: ["monthly"]
        dbt_environment: "{{ env_var('DBT_ENVIRONMENT') }}"
        meta:
          owner: "Data Engineering Team"
      ```
- **Python models read custom config via `dbt.config.meta_get`.** The
  dbt-databricks Python materialization populates `meta_dict` only for keys
  accessed through `dbt.config.meta_get(key)` in the Python source. Other
  patterns (`dbt.config.get("meta")[key]`, `dbt.config.get("meta").get(key)`)
  resolve to `None` at runtime — the wrapper macro does not expose the full
  `meta` dict.
    - Good:
      ```python
      dbt_env = dbt.config.meta_get("dbt_environment")
      db_host = dbt.config.meta_get("election_db_host")
      flags_dir = dbt.config.meta_get(
          "l2_haystaq_flags_sftp_dir", "/default"
      )
      ```
    - Bad:
      ```python
      dbt_env = dbt.config.get("dbt_environment")        # custom key at top of config: triggers deprecation
      dbt_env = dbt.config.get("meta")["dbt_environment"]  # returns None on dbt-databricks
      ```

## Building and Testing Models

When creating or modifying dbt models, always follow this workflow:

1. **Build the model** — Run `dbt run --select model_name` to materialize it.
2. **Inspect the data** — Run `dbt run-operation inspect_data --args '{"model": "model_name"}'` to review row counts, column types, null rates, and sample rows.
3. **Write tests informed by the data** — Use the inspect output to decide which tests are appropriate:
   - Add `not_null` tests to columns that are 100% populated and should stay that way (primary keys, foreign keys, core identifiers, boolean flags).
   - Add `unique` tests to primary key columns.
   - Add `accepted_values` tests to columns with a known set of valid values (e.g. status, result, stage columns). Note: `accepted_values` already skips nulls by default — do not add a redundant `config.where: "column is not null"`.
   - Add `dbt_utils.accepted_range` tests for numeric columns that have a logical bound (e.g. `voter_count >= 0`).
   - Add `dbt_utils.expression_is_true` for row-level invariants (e.g. `updated_at >= created_at`).
   - Do not add tests that are likely to fail on real data (e.g. cross-column ordering assumptions that may not hold for all rows).
4. **Run all tests** — Run `dbt test --select model_name` and confirm everything passes before committing.

## Naming Conventions

### Mart Models
Mart model filenames should use **domain-friendly names** that end users will
understand. Do **not** prefix mart models with `m_`. Use plain, descriptive
names like `candidacies.sql`, `candidates.sql`, `user_signups_by_month.sql`,
etc.

### Other Layers
- **Staging models**: `stg_<source>__<table>.sql` (e.g., `stg_airbyte_source__gp_api_db_user.sql`)
- **Intermediate models**: `int__<domain>_<object>_<year>.sql` (e.g., `int__civics_candidacy_2025.sql`)

## Terminology Definitions

### Key Terms
**Candidate**
*   An individual person who runs or has run for office
*   Example: "Jon Smith"
**Candidacy**
*   A specific instance of a candidate running for a particular position in a particular year
*   Example: "John Smith for Seattle Mayor 2026"
*   A Candidacy comprises a Candidate and an Election
**Election**
*   The full election cycle for a specific position in a specific year
*   Encompasses all stages (primary, general, primary runoff, general runoff)
*   Example: "Seattle Mayor 2026" (the entire election)
*   An Election comprises multiple Stages
**Election-Stage**
*   A single phase within an election (primary, general, runoff, or special variants)
*   Example: "Seattle Mayor 2026 Primary" or "Seattle Mayor 2026 General"
*   Values: Primary, General, Primary Runoff, General Runoff, Primary Special, General Special, Primary Special Runoff, General Special Runoff
**Candidacy-Stage**
*   The intersection of a candidacy and a specific stage
*   Contains vendor-specific IDs and stage-specific results
*   Example: "John Smith for Seattle Mayor 2026, Primary Results"
*   A Candidate Stage comprises a Candidate and a Stage

## Table Structure in Civics Mart
### Core Tables
#### 1\. **_Candidate_** **Table**
*   **Granularity:** One row per unique person
*   **Purpose:** Store individual candidate information
#### 2\. **_Candidacy_** **Table**
*   **Granularity:** One row per unique candidacy (person + election + year)
*   **Purpose:** Track when a candidate runs for a specific position/office in a specific year
*   **Example:** John Smith running for Seattle Mayor in 2026 = 1 row
*   **Note:** This allows easy counting of total candidacies without needing DISTINCT operations
#### 3\. **_Candidacy-Stage_** **Table**
*   **Granularity:** One row per candidacy stage
*   **Purpose:** Store detailed results and vendor IDs for each election stage
    *   **Includes:**Ballot Ready stage ID: `br_candidacy_id`
    *   DDHQ stage ID
    *   Stage-specific results and data
*   **Example:** John Smith's 2026 mayoral candidacy would have separate rows for:
    *   Primary
    *   General
    *   Runoff (if applicable)
#### 4\. **_Election_** **Table**
*   **Granularity:** One row per election (full election cycle)
*   **Purpose:** Represent the complete election (all stages combined)
*   **Example:** "Seattle Mayor 2026" = 1 row encompassing primary, general, and any runoffs
#### 5\. _Election-_**_Stage_** **Table**
*   **Granularity:** One row per election stage
*   **Purpose:** Break out individual stages of an election
*   **Example:** "Seattle Mayor 2026 Primary", "Seattle Mayor 2026 General" = separate rows
#### 5\. **_Voter_** **Table**
*   **Granularity:** ..
*   **Purpose:** To provide the historical voting records on individual voter basis
*   **Example**


## ID Mappings

| Defintion/<br>Level | GoodParty Mart Term (int) | BallotReady Term (ext) | DDHQ Term (ext) | HubSpot Term<br>(int) | Product DB Term (int) |
| ---| ---| ---| ---| ---| --- |
| Candidate | gp\_candidate\_id | [person\_id](https://developers.civicengine.com/docs/api/graphql/reference/objects/person) | candidate\_id | N/A | db\_user\_id |
| Candidacy | gp\_candidacy\_id |  | ? | hs\_contact\_id | campaign\_id |
| Election | gp\_election\_id | No direct equivalent but [position\_id](https://developers.civicengine.com/docs/api/graphql/reference/objects/position) closest | ? | N/A | N/A |
| Stage | gp\_election\_stage\_id | [race\_id](https://developers.civicengine.com/docs/api/graphql/reference/objects/race) | ddhq\_race\_id | N/A | N/A |
| Candidacy-Stage | gp\_candidacy\_stage\_id | [candidacy\_id](https://developers.civicengine.com/docs/api/graphql/reference/objects/candidacy) | candidacy\_id<br> | N/A | N/A |

### Internal IDs Mapping
*   **Product**
    *   `candidate.product_user_id` | Provides an candidate-level link to a `user` in the _Win_ product
    *   `candidacy.product_campaign_id` | Provides a candidacy-level link to a `campaign` in the _Win_ product
*   **HubSpot**
    *   `candidate.hs_contact_id` | Provides a candidate-level link to a `contact` in HubSpot
    *   `candidacy.hs_company_id` | Provides a candidacy-level link to a `company` in HubSpot
### Vendor IDs Mapping
*   **Ballot Ready:**
    *   `candidacy_stage.br_candidacy_id` | Provides candidacy-stage-level IDs for BallotReady Data
    *   `election_stage.br_race_id` | Provides election-stage ID for BallotReady Data
*   **DDHQ:**
    *   `candidacy_stage.ddhq_candidacy_id` | Provides candidacy-stage-level IDs for DDHQ Data
    *   `election_stage.ddhq_race_id` | Provides election-stage ID for DDHQ Data

### Post-ER identifier derivation (earliest-member mint)

The published `gp_*` identities are derived from entity-resolution clusters by
an **earliest-member rule**, not per-source attribute hashes: an id is the
salted-hash of the cluster member earliest by source-native `first_seen_at`
(ties broken by `source_name`, `source_id`), shared by every co-member. First-in
wins uniformly across sources, so the id is stable when a later record joins the
cluster, deterministic under splits, and safe under full refresh. A record in no
cluster mints from itself (single-member semantics).

*   `gp_candidate_id` → **`gp_person_id`**, minted in `int__civics_person_canonical_ids`
    from the person group's earliest member (person grain). `gp_candidate_id` is
    kept as an alias of `gp_person_id`.
*   `gp_candidacy_id` — minted in `int__civics_minted_candidacy_ids` from the
    candidacy-stage cluster's earliest member. Clusters are single-stage
    (election dates may differ within matcha's 10-day window), so the
    candidacy-grain id is the min minted id over the candidacy's stages;
    co-clustered candidacies converge because they share clusters.
*   `gp_election_stage_id` — minted in `int__civics_minted_election_stage_ids`
    from the election-stage cluster's earliest member (already stage grain).

`first_seen_at` is computed inline where each record's native id and timestamp
share a row (never rejoined): BR candidacy_created_at / office_holder_created_at,
gp_api campaign & user created_at, HubSpot createdate, TechSpeed date_processed,
DDHQ file time (floored at its first Airbyte load). Election stages use the BR race's native created_at;
TS/DDHQ election-stage keys are feeder-derived hashes, so their first_seen_at is
the source's first load time.


## Useful Links
[BallotReady Documentation](https://developers.civicengine.com/docs/api/graphql)

## Example schema for each of the 5 above tables

These may be expanded and/or denormalized per the "one big table" strategy as outlined above:

| Field Name | Display Name | Description | Data Type | tests |
|------------|--------------|-------------|-----------|-------|
| gp_candidacy_stage_id | GP Candidacy Stage ID | Primary key - unique identifier for candidacy stage | uuid (pk) | not-null |
| br_candidacy_id | Ballot Ready Candidacy ID | Ballot Ready candidacy ID | varchar | |
| ddhq_candidacy_id | DDHQ Candidacy ID | DDHQ candidacy ID | varchar | |
| gp_candidacy_id | GP Candidacy ID | Foreign key to candidacy table | uuid (fk) | not-null |
| gp_election_stage_id | GP Election Stage ID | Foreign key to election_stage table | uuid (fk) | not-null |
| candidacy_stage_result | Candidacy Stage Result | Result for this candidacy in this stage | varchar | |
| hubspot_contact_id | HubSpot Contact ID | The Contact ID number as it appears in HubSpot | int | |
| ddhq_candidate | DDHQ Candidate | DDHQ candidate name | varchar | |
| ddhq_candidate_id | DDHQ Candidate ID | DDHQ candidate ID | int | not-null |
| ddhq_race_id | DDHQ Race ID | DDHQ race ID | int | not-null |
| ddhq_candidate_party | DDHQ Candidate Party | DDHQ candidate party | varchar | |
| ddhq_is_winner | DDHQ Is Winner | DDHQ winner flag | boolean | |
| ddhq_llm_confidence | DDHQ LLM Confidence | LLM matching confidence score | double | |
| ddhq_llm_reasoning | DDHQ LLM Reasoning | LLM matching reasoning | varchar | |
| ddhq_top_10_candidates | DDHQ Top 10 Candidates | Top 10 candidates from DDHQ | varchar | |
| ddhq_has_match | DDHQ Has Match | Whether DDHQ match was found | boolean | |
| votes_received | Votes Received | Number of votes received in this stage | int | |
| vote_percentage | Vote Percentage | Percentage of votes received in this stage | double | |
| created_at | Created At | Record creation timestamp | timestamp | |
| updated_at | Updated At | Record last update timestamp | timestamp | |
