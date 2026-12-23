---
name: dsar-deletion
description: Process a data subject deletion request (CCPA right to be forgotten, GDPR erasure, DSAR) end to end. Given a person's contact details, sweeps every source that holds person-level data, records the identifiers in the suppression table, drives the source-system deletions in the order that stops re-ingestion, clears the warehouse copies, rebuilds downstream, and drafts the response. Use when handed a name, email or phone with a request to delete someone's data, when asked to scope what we hold about a person, or when working a DSAR / CCPA / right-to-be-forgotten ticket.
---

# DSAR deletion

Work a data subject deletion request from intake to response. The response deadline is
45 calendar days from receipt, so establish the receipt date before anything else.

## Scope decisions already settled

These came out of legal review on the first request. Do not re-open them per request.

- Logical deletion satisfies the statute. Do not purge or vacuum, and do not rewrite
  vendor files in S3.
- The L2 voter file is out of scope. We cannot delete from a third party's file and it
  re-ingests on every state refresh. Do not sweep it, do not suppress from it, and do not
  record a subject-to-`LALVOTERID` link anywhere.
- Vendor civic records (BallotReady, DDHQ, TechSpeed) are public records outside our
  control. We filter them at staging rather than chasing deletes through the vendor.
- gp-api owns deleting gp-api data. The app is responsible for finding and deleting
  the requester's rows in every table, including tables with no foreign key to `user`
  and uploaded contact lists that are not keyed to a person. The CDC mirror propagates
  the Postgres delete to Databricks, and a full refresh of the models downstream of the
  mirror removes the row, so gp-api tables are not swept through the register. Only
  `user` and `campaign` filter; the other `stg_gp_api__*` views do not, and a new one
  does not need to. If gp-api does not delete a row, it stays in Databricks. That is an
  accepted risk, and the fix belongs in the app.
- Stripe rows stay for financial recordkeeping. Anonymize the name, email and billing
  address; keep the transaction.
- No third-party notification is required.
- The request record itself is retained for 24 months as evidence. Never delete it.

## The suppression table

`goodparty_data_catalog.source_dsar.suppressed_identifiers`, one row per identifier per
request. Hand-curated by data engineers with `insert into` and `delete`; dbt reads it and
never writes it.

Presence means suppress. There is no flag. If a record is found but deliberately left
alone, document that on the ticket and leave it out of the table.

Staging models apply it with the `dsar_not_suppressed(column, identifier_type)` macro,
which owns the normalization. The accepted identifier types are the ones some filter
matches on; a type nothing filters is rejected by a dbt test, because a row of that type
would silently do nothing. The table's CHECK constraints reject blank, unnormalized and
unknown values.

Never put an identifier in the repo: no seed, fixture, test, comment or documentation
example. This repo is public.

## Step 0: intake

Confirm the requester was verified. CCPA requires it, and support owns it. Record how it
was verified on the ticket.

Collect the receipt date, the name, and every contact detail given. Compute respond-by as
receipt plus 45 calendar days.

Read the whole HubSpot conversation, not only the first message. The warehouse copy of
the ticket held only the opening message, and it is being retired, so read the conversation
in HubSpot itself. A later message may widen the request (a profile removal that becomes a
full deletion) or add identifiers.
The ClickUp custom field naming the HubSpot ticket has been wrong before, so match on
content and correct the field if it disagrees.

## Step 1: scope

```bash
cd analytics && uv run python ../.claude/skills/dsar-deletion/scope_subject.py \
    --name "First Last" --email someone@example.com --phone 555-555-5555 \
    --address "123 Example St"
```

Pass `--address` whenever the request includes one. A vendor or lead record often carries
the street address when it carries nothing else you can match on.

Read the ANCHOR block first. It reports exact-surname counts per person-bearing source;
any non-zero is a record to act on. Then read the fuzzy hits. Surnames are matched by
substring, so hyphenated and mis-split names still land, at the cost of false positives
(a search for "Mboh" also returns "Schlumbohm"). Read the row before treating a fuzzy hit
as a match.

Rerun the sweep with every identifier the first pass surfaces. A vendor record often
carries a different email or phone than the request, and those need registering too.

The sweep reads raw sources, never the filtered staging models, so it reports what we
hold regardless of who is already suppressed. Probes that error are not clear; check them
by hand. `--deep` adds the `airbyte_internal` raw JSON, which is slow enough to be off by
default.

The two `historical.ballotready_records_sent_to_*` probes are worth reading even on a
clean sweep: they record what we sent onward to HubSpot and TechSpeed.

## Step 2: record the identifiers

Insert one row per identifier the sweep surfaced. The sweep prints an insert template
with the columns filled in.

The rule: match on the identifier that belongs to exactly one person in that source.
First-party sources, where an email or phone is the person's own, check their record id
and the personal contact fields. Vendor civic records check the vendor's id only. In the
BallotReady officeholder file a phone is shared by two or more people a third of the
time, and one switchboard number is shared by 287 officeholders.

Which type each source is filtered on:

- `gp_api_user_id`: gp-api users and campaigns, Amplitude events. Segment is not filtered
  in the warehouse; its control is suppression at Segment (Step 3).
- `hs_contact_id`: HubSpot contacts, the contacts archive, feedback submissions, and the
  companion loader's contact-to-company landing. The owners archives are excluded on purpose:
  an owner's email is a colleague's personnel data, and a colleague's own request is a
  personnel process, not a data-subject sweep.
- `email`, `phone`: gp-api users and the HubSpot contacts, calls, feedback submissions
  and contacts archive models. HubSpot companies match on the candidate email only,
  because a company phone can be a shared campaign line. First-party only.
- `br_person_id`, `br_candidacy_id`: BallotReady candidacies and office holders, the
  Airflow BallotReady person, candidacy and office-holder feeds, the `int__ballotready_api_*`
  rebuilds, and both TechSpeed feeds, which resolve through BallotReady (officeholders by office
  holder id, candidates by race plus name). An office-holder term is suppressed by its person id,
  or by the candidacy that won it.
- `ddhq_candidate_id`: DDHQ election results, valid and invalid.

Record the BallotReady ids whenever the sweep finds a BallotReady record; they are the
only handle the filters have on vendor civic data. The person id covers every candidacy
and term, a candidacy id covers that one.

Never register a shared value. The sweep ends with a register guard that counts how many
distinct people each proposed email and phone matches in gp-api and HubSpot. Above one is
a campaign inbox or an office line; suppress that person through their ids instead. A
warn-level dbt test repeats the check nightly.

Phones are stored as digits with any leading US country code dropped. The filters
normalize both sides the same way, so `+1 (202) 555-0100` in a source still matches
`2025550100` in the register.

## Step 3: delete at the sources, in this order

Order matters. Clearing a warehouse copy before its source means the next sync restores it.

1. HubSpot. Confirm the person is excluded from `mart_sales_reverse_etl.candidacy_hubspot`
   and `candidacy_techspeed` first, or the reverse-ETL recreates them. Then use the GDPR
   delete endpoint, which blocks recreation with the same email.
2. gp-api. Run the admin delete flow (Postgres row, Clerk user, Stripe subscription).
   Then check the tables with no foreign key to `user` by hand: `campaign_plan_version`,
   `chat_message`, `website_contact`, `poll_individual_message`, `voter_file_filter`.
3. Clerk. Confirm the delete landed rather than assuming the cascade worked.
4. Stripe. Anonymize the customer, charge and invoice records. Keep the rows.
5. Segment. Deletion plus suppression API. Suppression is the part that matters, because
   the warehouse sync repopulates `segment_storage` otherwise.
6. Amplitude. User privacy deletion API. This does not touch our copy.
7. Files we own. Redact their rows from the DDHQ `goodparty_ddhq_master.csv` in Drive,
   the TechSpeed Drive CSVs, and `s3://goodparty-external-data-share/incoming/techspeed/`.
   Leave the BallotReady S3 drops and API landings alone; the staging filter covers them.
   The DDHQ pipeline reads each Drive file once, so after redacting a DDHQ file, run a
   full refresh of the `ddhq_gdrive` pipeline for `raw.ddhq` to drop the rows.

## Step 4: what the warehouse keeps

The staging filter is the control. Once the identifiers are registered, every model from
staging down excludes the person on its next build, and a source that re-ingests them
cannot bring them back. We do not delete rows from the warehouse copies of source
systems: they re-ingest, logical deletion meets the statute, and purpose limitation keeps
them from being read.

Copies upstream of the filter that still hold the rows:

- `airbyte_source.*` landing tables and the insert-only `airbyte_internal` raw JSON. The
  gp-api source replicates by Xmin, not CDC, so a Postgres delete never reaches them.
- `raw.amplitude.*`, the Lakeflow Connect Amplitude export that replaced the
  Airbyte stream. Amplitude's privacy deletion API reaches it only if the connector
  re-exports the affected days.
- `raw.ballotready.*`, the loader DAG's append-only landing that replaced Airbyte's
  BallotReady S3 tables. Vendor civic records, filtered at staging rather than deleted, so
  the staging filter is the control and a replay re-applies the register after it. The drops
  stop on 2027-01-01; this and `airbyte_source.ballotready_s3_*` stay as frozen copies.
- `raw.techspeed.candidates`, the native Google Sheet landing that replaced Airbyte's
  TechSpeed candidate CSVs. Filtered at staging by the same register, so the staging
  filter is the control and a replay re-applies the register after it; the frozen
  `archives.airbyte_source__techspeed_gdrive_candidates_archived_20261222` copy stays.
- `airflow_source.ballotready_person_raw`, `..._candidacy_raw` and `..._office_holder_raw`, the
  `extract_ballotready` API landings. Append-only, and every pull lands the person again, so
  they always hold a suppressed person. The office-holder landing carries the name, office
  contacts and mailing address in `payload`.
- `raw.hubspot.companion_contact_company_associations`, the companion loader's contact id to
  company ids landing. It holds `contact_id` and no name, email or phone, so the sweep
  reaches it through the contact ids the HubSpot copies resolve. Append-only, so an id a
  later snapshot drops is still there.
- `raw.hubspot.companion_activity_contact_associations`, the companion loader's activity id to
  contact ids landing. It holds the activity id and a JSON array of contact ids, no name,
  email or phone, so the sweep reaches it through the contact ids the HubSpot copies resolve.
  Append-only, so an id a later snapshot drops is still there.
- `stg_airflow_source__ballotready_person_raw`, `..._candidacy_raw`, `..._stance_raw` and
  `..._endorsement_raw`, incremental merges. Their filters stop new rows and the downstream `int__` views
  re-filter, but a row already merged stays until a `--full-refresh` of that model.
- `snapshot__m_election_api__person`. A snapshot closes a row rather than deleting it.
  The three `snapshot__hubspot_api_*` tables are no longer probed: the contacts copy below
  replaced the contacts one, and nothing has ever probed the companies or deals snapshots.
  The tables themselves still exist until batch 2 drops them, so sweep them by hand until
  then.
- `archives.airbyte_source__hubspot_api_*_20260122` and
  `archives.airbyte_source__hubspot_api_*_20261210`, the January and December copies of the frozen
  HubSpot engagement, call, contact and owner streams. The December engagement and call copies are
  unfiltered.
- `archives.snapshot__hubspot_api_contacts_20261210` and
  `archives.snapshot__hubspot_api_companies_20261210`, the copies the 2025 civics chain and the
  contact-to-company backstop read next. Both were filtered against the register on the copy date,
  so they hold no one registered before then. A person registered after it stays in the copy, as
  they stay in `airbyte_source`: the register plus the staging filter is the control, and the
  copy-time filter was a one-time cleanup, not a standing guarantee. The contact filter removed all
  13 versions of the 3 registered ids, and the companies filter removed none, so neither copy can
  promote a lower-ranked version of a suppressed object.

  The contact and company probes read these copies. No probe reads the frozen
  `airbyte_source.hubspot_api_*` tables or the three `snapshot__hubspot_api_*` tables any longer,
  though those tables still exist until batch 2 drops them: a subject whose rows sit only there
  has to be found by hand until then. The whole-contact probe reads every version of the contacts
  copy so a subject whose record was later closed is still found, while the surname anchor and the
  guard read the open versions because both count people.

  The tickets probe is removed: tickets have no copy, and a ticket's conversation is read in
  HubSpot itself. Until batch 2 drops the frozen tickets table, check it by hand.

  No probe reads a HubSpot activity table, frozen or archived. That is an accepted gap, not a
  property of the copies: the frozen engagement and call tables were never probed, so a subject
  whose only record is a call, email, meeting or note is not found by the sweep and has to be
  searched by hand. Adding those probes is its own change.
- `historical.ballotready_records_sent_to_*`, `model_predictions.candidacy_ddhq_matches_*`.
- `airbyte_source_finance.*`, the Stripe and QuickBooks landing tables, and
  `raw.stripe.*`, the Stripe loader's landing. Finance staging applies no suppression
  filter, so `mart_finance` carries what they hold. Anonymizing a customer in Stripe
  reaches its landed row on the next sync or re-list, but a finalized Stripe invoice keeps
  the customer's name, email, phone and address: finalization makes those fields immutable.
  The Stripe landing is append-only, so earlier snapshots of a customer row stay too.

Apart from the finance models above, everything from staging down, including PR and dev
schemas, is a derived copy that the next rebuild clears. Do not chase those by hand.

- `int__user_hubspot_note_summary` is exempt from `--full-refresh`, so a rebuild does not
  clear it. Its post-hook deletes a user's summary once any engagement it was written from
  leaves `int__user_hubspot_note_items`, so the next ordinary build removes the person.
  Confirm the row is gone after Step 5.

## Step 5: rebuild downstream, in this order

Entity resolution sits in the middle of the chain: matcha reads the `int__er_prematch_*`
models and writes `er_source.*`, which the person and candidacy marts read back. Rebuild
the marts before matcha has rerun and they carry the person from the previous clustering.

1. Rebuild the BallotReady tables if they have not been built since the register insert.
   They are tables, so their suppression filter applies when they are built, not when they are
   read. The two S3-named staging tables are built from the API rebuilds, and every
   `int__er_prematch_*` reads them. Full-refresh the four incremental API feeds that carry
   a person too (person, candidacy, stance, endorsement), since a row merged before the
   insert stays otherwise:

   ```bash
   dbt build --full-refresh --select stg_airflow_source__ballotready_person_raw stg_airflow_source__ballotready_candidacy_raw stg_airflow_source__ballotready_stance_raw stg_airflow_source__ballotready_endorsement_raw
   dbt build --select int__ballotready_api_candidacies int__ballotready_api_office_holders stg_airbyte_source__ballotready_s3_candidacies_v3 stg_airbyte_source__ballotready_s3_office_holders_v3
   ```

2. `dbt build` the `int__er_prematch_*` models.
3. Rerun matcha, so `er_source.*` regenerates without the person.
4. `dbt build --full-refresh` on the affected selectors downstream, which clears
   `mart_civics` and `mart_analytics`.
5. Rebuild every election-api mart and confirm each one was built after the register
   insert. The sync copies whatever these tables hold when it runs, and
   `m_election_api__candidacy` is not always rebuilt alongside
   `m_election_api__person`; a candidacy that survives keeps the candidate page live
   even after the person row is gone.

   ```bash
   dbt build --select "path:models/marts/election_api"
   ```

   ```sql
   select table_name, last_altered
   from goodparty_data_catalog.information_schema.tables
   where table_schema = 'dbt' and table_name like 'm\_election\_api\_\_%'
   order by last_altered
   ```

   Every `last_altered` must be later than the request's `created_at` in the register.
   Do not rely on the nightly sync until this holds.
6. Run the `sync_election_api` DAG. It rebuilds all 13 tables and swaps set-wise, so
   once step 5 holds, the person is removed from the serving database.

## Step 6: verify

Rerun the sweep and expect the same hits to be gone. Pass `--gp-api-user-id` when the
subject had a gp-api account, because the Amplitude probe otherwise resolves the id from
the user row that Step 3 deleted. Then check the serving systems directly rather than the
marts: election-api Postgres, people-db, and gp-api.

## Step 7: respond and close

Respond before the respond-by date. Say what was deleted by category, and say plainly
what was retained and why: Stripe records under financial recordkeeping, publicly
available candidacy and officeholder records, third-party voter file data we do not
control, and security and audit logs.

Keep the request record. Close the ticket and update the linked HubSpot ticket.

## Gotchas

- A person can hold several identifiers of the same type. HubSpot merges mint a new
  contact id, so a subject may have more than one. Insert a row for each.
- `dbt_cloud` needs SELECT on `source_dsar` for the staging filter to run. It has
  catalog-wide SELECT today, so tightening that grant would break the filter quietly.
- Purpose limitation is the real compliance risk. The anti-join in staging is a permitted
  use. A `left join` that adds a "requested deletion" flag to a user table is not. Never
  join this table into a mart or expose it in a BI tool.
- Deleting a vendor civic record removes the person from opponent research and contrast
  generation for their race. Confirm with product before filtering a candidate or
  officeholder.
- Two people with the same first and last name in the same BallotReady race cannot be
  told apart by the TechSpeed candidate filter. Accepted; note it on the ticket if it
  happens.
- A TechSpeed candidate row without a BallotReady race id cannot be reached by that
  filter at all. Every row carries one today and a warn-level test says so; if that
  changes, redact the row in the Drive file (Step 3.7).
