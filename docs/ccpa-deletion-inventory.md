# Data platform DSAR deletion inventory

Where an individual's data lands in the data platform, for scoping a data subject
deletion request. Covers every person, not only GoodParty.org users.

This inventory predates the legal review. The settled process, including the decision
not to delete from warehouse copies, is in `.claude/skills/dsar-deletion/SKILL.md`;
where the two disagree, the skill wins. The Delete column below records what would be
needed for a physical delete and is kept for reference.

## Group A: product data

Clear obligation since this is data the person gave us:

| Where | What | Find by | Delete | Comes back? |
|---|---|---|---|---|
| gp-api Postgres (`gpdb`, prod cluster) | `user`, plus `campaign`, `campaign_plan`, `campaign_plan_version`, `ai_chat`, `chat_conversation`, `chat_message`, `annotation*`, `artifact_feedback`, `outreach`, `poll`, `poll_individual_message`, `website`, `website_contact`, `website_view`, `tcr_compliance`, `elected_office`, `organization`, `ecanvasser*`, `meeting_briefing`, `voter_file_filter` | `user.id`, `user.email`, `user.clerk_id` | Product-side delete. gp-api owns finding and deleting the requester's rows in every table, including tables with no FK to `user` and uploaded contact lists. Rows the app does not delete stay in Databricks. | No, once removed at source |
| Databricks `airbyte_source.gp_api_db_*` | 36 incrementally replicated streams, synced hourly | `id`, `email` | See mechanic 1 above | Only if the Postgres row still exists |
| Databricks `raw.gp_api.*` | The Lakeflow CDC mirror of `gpdb`, one table per published `public` table. It replaces the Airbyte streams above, which stopped on 2026-11-17. | `id`, `email`, phone | Nothing to do here. The mirror propagates the Postgres `DELETE`, and a full refresh of the models downstream of it removes the row. This is why gp-api staging mostly does not filter the register. | No, once removed at source |
| Databricks `airbyte_internal.airbyte_source_raw__stream_gp_api_db_*` | Insert-only raw JSON of every version ever extracted. 159 raw tables across all sources. | JSON payload search | Explicit `DELETE`. A stream resync does not necessarily clear prior generations. | No |
| Databricks marts | `mart_civics.users`, `campaigns`, `people`, `candidate`, `candidacy`, `elected_officials`; `mart_analytics.users_win_base`, `users_serve_base`, `users_win_candidacy`, `users_serve_activity`, `leads_win_candidacy`, `prospects`, `pmf_survey_responses`, `win_user_satisfaction_responses` | `gp_api_user_id`, email | Falls out of a full refresh once upstream is clean | No |
| `raw.hubspot.companion_contact_company_associations` | The companion loader's landing of each contact's linked company ids. `contact_id` and `company_ids_json` only: no name, email or phone. | `contact_id` | Kept for reference and filtered downstream rather than deleted. The staging model applies `dsar_not_suppressed` on the contact row it joins. | No, once the loader stops seeing the contact |
| election-api Postgres (prod) | `Person`, `Candidacy`, `OfficeHolder`, `Stance` | `Person.slug`, `Person.gp_api_user_id` | Nothing to do directly. The `sync_election_api` DAG rebuilds all 13 tables and swaps them set-wise, so removing the person from `m_election_api__person` removes them from election-api on the next run. | No, as long as the mart excludes them |
| Segment (`segment_storage` catalog, `gp_api` and `web_app` schemas) | `identifies`, `tracks`, `users`, plus ~12 named event tables per source. Behavioral history keyed to the user. | `user_id`, `anonymous_id`, email trait | Segment has a deletion and suppression API. This catalog is written by Segment's own warehouse sync, not Airbyte, so it will be repopulated unless suppression is set at Segment. | Yes, without suppression |
| Amplitude (`raw.amplitude.events`, and the retained `airbyte_source.amplitude_api_events`) | Event stream keyed on `user_id` and device id | `user_id` | Amplitude has a user privacy deletion API. Deleting in Amplitude does not clean our copy; the copies need their own delete. | Yes, in our copy, unless deleted there too |
| Stripe (`raw.stripe.*`, `airbyte_source_finance.stripe_api_*`, `mart_finance.stripe_*`; the pre-cutover `airbyte_source.stripe_api_*` and `dbt_stripe.*` copies until they are dropped) | `customers`, `charges`, `invoices`. Name, email, billing address. The `extract_stripe` DAG lands append-only snapshots in `raw.stripe`, one row per changed read of an object, so every earlier version of a customer row stays until dropped. | Stripe customer id, email | Possibly(?) a retention exemption. See open questions. | n/a |
| ClickUp (`airbyte_source.clickup_*`) | Support and ops tasks. May quote the person's name or email in task text or comments. | Free-text search on `clickup_task`, `list_comments` | Manual. Low volume. | Yes, if the task still exists |

## Group B: third-party civic records

This is the ambiguous group. It is public-records data about candidates and
officeholders, obtained from vendors.

BallotReady person-level data reaches us two ways. From 2027-01-01 only the first is live.

1. **The CivicEngine GraphQL API**, pulled by the `extract_ballotready` Airflow DAG into
   `airflow_source.ballotready_*_raw`. Three of those landings carry people: `person`
   (names, contacts, bio, URLs), `candidacy` (the candidate's person id and parties) and
   `office_holder` (the person's name, office contacts and mailing address). The rest
   (`election`, `position`, `position_to_place`, `race`, `place`, `mtfcc`, `issue`,
   `position_geofence` and the other lookups) are race, office and place level only. The
   email and phone fields on `place` and `position` are an election or filing office's,
   not an individual's.
2. **The S3 CSV drops** (`candidacies_v3`, `office_holders_v3`, `recruitment_v1`), which
   stop on 2027-01-01 when the contract ends. Their warehouse copies stay frozen after
   that and still hold the rows.

The three tables downstream models read, `stg_airbyte_source__ballotready_s3_candidacies_v3`,
`..._office_holders_v3` and `..._recruitment_v1`, kept their S3 names but are rebuilt from
the API (`int__ballotready_api_*`), plus the S3 rows the API no longer returns. Both
layers are filtered with `dsar_not_suppressed`, and so is every API staging model that
carries a person: person, candidacy, office holder, and the candidate's stances and
endorsements (by candidacy, or by the person the candidacy landing names).

Re-querying the API can bring a suppressed person back into the landing tables; it
cannot bring them past staging. The register is the control, as for the S3 drops.

| Where | What | Find by | Delete | Comes back? |
|---|---|---|---|---|
| `airflow_source.ballotready_person_raw`, `..._candidacy_raw`, `..._office_holder_raw` | API landings: person names, contacts and bio; candidacies keyed on the person id; office-holder terms with the person's name, office contacts and mailing address. Append-only: every pull lands a new row per id. | `requested_id`, `$.person.databaseId`, name in `payload` | Kept. Filtered by `dsar_not_suppressed` at staging, like the S3 copies. | Yes, on every pull. |
| `s3://goodparty-ballotready/` | `candidacies_v3_*.csv`, `office_holders_v3_*.csv`, `recruitment_v1_*.csv`. Vendor drops, one file per delivery, all vintages retained. | Name search in CSV | Vendor-supplied files. Deleting our copies is possible but the next drop reintroduces the record. | No, after 2027-01-01. The contract ends and the drops stop. |
| `airbyte_source.ballotready_s3_candidacies_v3`, `..._office_holders_v3`, `..._recruitment_v1` | Candidate and officeholder records with names, and contact details on some rows | `id`, name | Kept. Frozen since 2026-11-16, and filtered at staging. | No |
| `raw.ballotready.candidacies_v3`, `..._office_holders_v3`, `..._recruitment_v1` | The same records landed by the loader DAG, one row per id per weekly export, append-only | `id`, name | Kept for reference. Vendor civic records are filtered by `dsar_not_suppressed` downstream rather than deleted. | No, after 2027-01-01, when the weekly lands stop |
| `archives.airbyte_source__techspeed_gdrive_candidates_archived_20261222`, `..._officeholders_...`, `..._marketing_data_enrichment_...` | Contact enrichment, frozen copies of the Airbyte tables taken 2026-12-22. This is the most sensitive part of group B because enrichment adds personal contact details that are not in the public record. | Name, email | `DELETE`, plus remove the source CSV | No. Airbyte is off, so nothing writes these copies again. |
| `raw.techspeed.candidates` | Native Google Sheet landing of the candidate feed, re-landed from the Drive Sheet. Same contact enrichment fields as the frozen Airbyte candidate table. | `first_name`, `last_name`, `email`, `phone`, `phone_clean`, `street_address` | Kept. Vendor records are filtered by `dsar_not_suppressed` at staging rather than deleted; the steering is the register, as for `raw.ballotready.*`. | Yes, on a full refresh of the Sheet pipeline if the Drive Sheet still holds the rows |
| Google Drive folder `1LkfBb77fpxrJ-PL8QvWbISyWCW9PHmUm` | TechSpeed candidate and officeholder CSVs, `*_clean_utf8_nobom.csv` | Filename plus row search | Delete or redact rows in the Drive files | No, once TechSpeed stops sending them |
| Google Drive folder `1vz1o0JYF-ZikQlj650Cxiz8x9Ka4qIiX` | DDHQ election results, `goodparty_ddhq_YYYYMMDD.csv` per delivery plus `goodparty_ddhq_master.csv` | Candidate name | Delete or redact rows. This is the source you asked about; the files are ours to edit in our Drive. | No, if DDHQ stops sending the record. The pipeline reads each file once, so a redacted file only reaches `raw.ddhq` with a full refresh of `ddhq_gdrive`. |
| `raw.ddhq.election_results`, `..._master` | The Drive files landed by the Lakeflow Connect pipeline `ddhq_gdrive` as `sp_ddhq_loader`, one row per file row, each file read once | `candidate_id`, name | `DELETE`, after redacting the Drive files | Yes, on a full refresh of `ddhq_gdrive`, if the Drive files still hold the rows |
| `raw.ddhq.elections_reported_races`, `..._upcoming_races` | Race-level only, from the DDHQ Elections Sheet, keyed on `race_id`. No individuals. | n/a | Nothing to do | n/a |
| `airbyte_source.ddhq_gdrive_election_results`, `..._master` | Airbyte's copy, frozen once its connector is off | `candidate_id`, name | `DELETE` | Not after the connector is off |
| `airbyte_source.ddhq_elections_gsheet_*` | Race-level only, keyed on `race_id`. No individuals. | n/a | Nothing to do | n/a |
| `s3://goodparty-external-data-share/incoming/techspeed/candidates_*.csv` | TechSpeed drops. No active Airbyte connection reads this today. | Name | Delete files | No |
| `er_source.*` (6 tables) | Splink entity resolution output. Names, and the pairwise tables hold name comparison features. | Name, `br_candidate_id`, cluster id | Regenerated by the matcha container, so it needs the inputs clean first, then a rerun | Yes, on the next matcha run |
| `model_predictions.candidacy_ddhq_matches_*` (6 dated tables) | Gemini name-matching output between DDHQ and candidacies | Name | `DELETE`. These are frozen one-time loads, so no rerun risk. | No |
| `historical.ballotready_records_sent_to_hubspot`, `..._sent_to_techspeed` | Log of which records we disclosed to HubSpot and TechSpeed | Name, id | `DELETE`. Worth reading first: it tells you whether this person's data was sent onward, which affects who else has to be notified. | No |
| `exports_zapier.*` | Zapier-facing candidate views | Name | Rebuild after upstream is clean | No |

**Product implication:** Deleting a BallotReady or DDHQ record removes
the person from `m_election_api__person`, `m_election_api__candidacy`, and
`m_election_api__office_holder`, which is what campaign plan generation reads. The
visible effects are: the person disappears from opponent research and contrast
generation for their race, their race may show fewer or no opponents, and if they hold
office, elected-official surfaces lose them.

For very few deletes, this is *probably* an acceptable product impact, so the
consideration is likely more around necessity to delete from Group B entirely.

## Group C: L2 voter file

| Where | What | Find by | Delete | Comes back? |
|---|---|---|---|---|
| `s3://goodparty-databricks-workspace/l2_data/from_sftp_server/VMFiles/prod/<STATE>/` | Raw `VM2--<ST>--<date>-DEMOGRAPHIC.tab` and `-VOTEHISTORY.tab`. Every vintage is retained. Alabama alone has deliveries from 2025-05-20 onward at roughly 7 GB each. | `LALVOTERID` | Rewriting multi-GB tab files to remove one row is impractical. Realistically this is a suppression problem, not a deletion problem. | Yes, on every refresh |
| `dbt_source.l2_s3_<state>_demographic`, `..._uniform`, `..._vote_history` (about 150 state tables) | Name, address, phone, and modeled demographics | `LALVOTERID` | `DELETE`, but these are rebuilt from S3 | Yes |
| `dbt.snapshot__int__l2_nationwide_uniform` | SCD2 history of the national uniform table, keyed on `LALVOTERID`, `check_cols` includes name and address fields. Every past version of the record. | `LALVOTERID` | `DELETE`. A `dbt snapshot --full-refresh` would drop all history for everyone, which is not what you want. | No, once the upstream row is suppressed |
| gp-api voter Postgres, `Voter<STATE>` tables | Per-state voter tables written by `write__l2_databricks_to_gp_api` (still enabled). Names, addresses, phones. | `LALVOTERID` | `DELETE`. The writer upserts, so it will not remove a row on its own. | Yes, if still in Databricks |
| people-api Postgres (dated RDS clusters) | Full voter serving tables, loaded by `people-api-loader` | `LALVOTERID` | `DELETE` on the live cluster | Yes, the next monthly load rebuilds from Databricks |
| `s3://gp-people-loader-us-west-2/voter_export_<date>/` | Voter extracts staged for the Postgres COPY. `teardown` deletes the prefix, so check whether it ran for each past date. | `LALVOTERID` | Delete leftover prefixes | No |
| RDS snapshots `gp-people-db-<date>-<env>-final`, plus 14-day automated backups | Full voter data | n/a | Delete manual snapshots. Automated backups age out in 14 days. | n/a |
| `mart_mban2026.deid_voters` | Already de-identified: names and contact removed, addresses hashed, `LALVOTERID` retained for linkage | `LALVOTERID` | Retaining `LALVOTERID` means it is pseudonymized rather than anonymized, so it probably still counts as personal information. Worth a legal read. | Rebuilt monthly |
| `gp_api_voters`, `m_people_api__districtvoter`, `int__l2_nationwide_uniform*`, `int__voter_turnout_inference`, `model_predictions.voter_turnout_scores_20260730` | Voter-level rows and per-voter turnout scores | `LALVOTERID` | Full refresh once upstream is clean | No |

## Group D: copies, history, and backups

- dbt PR review schemas (either orphaned or in-flight). We should probably just
clean these all up and implement a fail safe scheduled "tidy" job going forward.
- Personal dbt dev schemas: `dbt_dball`, `dbt_hugh`, `dbt_hugh_source`, et.c
- `private_alex_day`, `private_amanda`, `private_nigel`, `private_nikao`,
  `private_samuel`, `private_tristan`.
- `dbt_staging`, `dbt_staging_source`, `dbt_preview`, `sandbox`, `models_mban`.

**dbt snapshots.** Five snapshot tables in the `dbt` schema, with duplicates in
`dbt_staging` and various PR schemas:

- `snapshot__hubspot_api_contacts`, `..._companies`, `..._deals`. These retain every
  past version of a HubSpot contact. Deleting the contact in HubSpot does not touch
  them, and because the strategy is `timestamp` on `updatedAt`, a deleted contact just
  stops updating.

  The three definitions are retired from dbt and the tables drop with the rest of the frozen
  HubSpot feed in batch 2: the 2025 civics chain reads the `archives` copies below instead, and
  deals retired with its staging model. No probe reads them any longer; the contacts snapshot was
  the only one probed, and that probe moved to the contacts copy below. Nothing has ever probed the
  companies or deals snapshots. Until batch 2 runs, the three tables still exist in the warehouse
  and must be swept by hand.
- `snapshot__int__civics_person_canonical_ids`. Person id mint history, `hard_deletes:
  invalidate`, so removal is recorded rather than erased.
- `snapshot__int__l2_nationwide_uniform`. Covered in group C, but this deletion
will need to be handled separately (or we just drop the whole table)

**`archives` schema.** `airbyte_source__hubspot_api_contacts_20260122`,
`..._companies_20260122`, `..._engagements_20260122`. Point-in-time HubSpot copies from
January.

Also the December copies `airbyte_source__hubspot_api_engagements_20261210`,
`..._engagements_calls_20261210`, `..._owners_20261210`, `..._owners_archived_20261210`,
`snapshot__hubspot_api_contacts_20261210` and `snapshot__hubspot_api_companies_20261210`. The two
`snapshot__` copies were filtered against the register on the copy date; the others were not. A
person registered after the copy date stays in all of them, as they stay in `airbyte_source`, so
the register plus the staging filter is the control.

The contact and company probes read the December copies, and none reads the frozen
`airbyte_source.hubspot_api_*` tables or the three `snapshot__hubspot_api_*` tables any longer. The
frozen tables still exist until batch 2 drops them, so a subject whose rows sit only there is found
by hand until then, not by the sweep.

The tickets probe is removed: tickets have no copy, and a conversation is read in HubSpot itself.
`airbyte_internal`'s raw JSON is still read live; it is not dropped by the same change.

**Other copies to check:** Databricks Delta time travel on every touched table, dbt
Cloud run artifacts and logs, Airflow task logs on Astronomer (the loader logs row
counts, not rows, but worth confirming), and `sigma_writeback` plus
`temp_file_storage` schemas. **This may be exempt from CCPA as "write-only logs"
that may be kept for compliance and securtiy purposes.**

## Group E: external processors

Legal review settled that the request does not have to be forwarded to processors we
sent the data to (TechSpeed, Clerk, Stripe, Peerly).

**HubSpot.** Delete in HubSpot first. HubSpot has a GDPR delete endpoint that permanently
deletes and blocks re-creation with the same email, which matters because the sales
reverse-ETL feeds (`mart_sales_reverse_etl.candidacy_hubspot`, `candidacy_techspeed`)
push candidate records back into HubSpot. Confirm the person is excluded from those two
models before the GDPR delete.

**Clerk** holds the auth identity.

**Peerly and Ecanvasser** hold voter contact data, not just user data, so they matter
for group C as well.
