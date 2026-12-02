# BallotReady S3 loader

`load_ballotready_s3` lands BallotReady's weekly S3 CSV exports in `raw.ballotready`. It replaces
Airbyte, which ingested these until it was paused after its 2026-11-16 load; the frozen
`airbyte_source.ballotready_s3_*` tables stop at that week's file. It runs as the loader's own
Service Principal, `sp_ballotready_loader`, and never as the shared `airflow` principal.

| Task | Lands |
|---|---|
| `candidacies_v3` | `candidacies_v3` |
| `office_holders_v3` | `office_holders_v3` |
| `recruitment_v1` | `recruitment_v1` |

Monday 10:00 UTC (`0 10 * * 1`). All three files had landed by 09:03 UTC on each of the last
twelve Mondays, so the hour of slack is real. A daily schedule would add six runs a week that can
only find nothing new.

## Airflow only orchestrates

Every statement runs server-side in Databricks. `COPY INTO` reads
`s3://goodparty-ballotready` through the Unity Catalog storage credential that
`gp-terraform-dataplatform` already created, so neither the data nor an S3 credential passes
through Airflow, and nothing here lists the bucket. The only secret is the SP's OAuth secret.

The SQL lives in `include/custom_functions/ballotready_s3.py`, not in the DAG, so it can be unit
tested without Airflow.

## The tables are created by the loader

The DAG issues `CREATE TABLE IF NOT EXISTS` before its first `COPY INTO`, so the loader owns its
landing tables and needs no grant on them afterwards. That matches the Bifrost and HubSpot
companion loaders. `raw.ballotready`, the schema grant, `READ_FILES` on the bucket and `CAN_USE`
on the Starter warehouse come from the Terraform that is already deployed; no column type or
statement lives in Terraform.

## Idempotent by construction

`COPY INTO` skips a file it has already loaded, even if the file changed, so a re-run loads
nothing and a retry after a partial failure is safe. There is no listing task, watermark or
anti-join, and no prune: the landing is append-only, like every other job's record here.

`_source_filename_date` is parsed from the file's name rather than taken from its modification
time, because modification time is when the object was written, not which Monday's export it is.
A late re-delivery of an old vintage would otherwise outrank a newer one in the staging dedupe.

## The cutoff does not move

The weekly statement carries `modifiedAfter` at the 2026-11-16 freeze instant, a literal. Every
Monday after the freeze is newer, so nothing is skipped, and the pre-freeze files that Airbyte
already landed stay out. If BallotReady were to re-deliver an old vintage with an old
modification time it would be skipped; that is the accepted trade for not needing per-run state.

## Ten older deliveries load once

Ten files between 2025-07 and 2026-11 are missing from Airbyte's tables. Each stream's one-time
statements catch up its own and are a no-op after the first run. They run *after* the weekly
statement, so a bad older file can never block the Monday load. Office holders needs three of them
because its nine files carry three header shapes; a column a shape lacks is projected as a typed
`NULL`, since the table has the column and `FAILFAST` rejects a row whose field count disagrees
with the projection.

Recruitment has no one-time statements: it is outside the dbt read path, so nothing consumes it.

## CSV options are not optional

The exports contain quoted fields holding newlines and doubled quotes. COPY INTO's CSV defaults
(`multiLine` false, a backslash escape, `PERMISSIVE`) split those rows and mangle values without
reporting a corrupt file. Every statement sets `multiLine`, `escape = '"'` and
`mode = 'FAILFAST'`, so a row whose field count disagrees fails the task instead of landing wrong.

## Variables and connections

Set in **astro-prod only**. There is no dev loader SP, so an unset Variable fails the run rather
than borrowing the shared connection.

| Name | Kind | Value |
|---|---|---|
| `ballotready_s3_databricks_conn_id` | Variable | `databricks_ballotready_loader` |
| `databricks_ballotready_loader` | Connection (Databricks) | host, the Starter warehouse `http_path` in `extra`, `login` the SP's client id, `password` the SP's OAuth secret |
| `ballotready_s3_landing_schema` | Variable | `raw.ballotready` |

**`ballotready_s3_databricks_conn_id` has no fallback** to the shared `databricks_conn_id`. That
Variable resolves to the `airflow` Service Principal, which runs every other DAG and must not hold
a raw writer role, so a missing loader Variable has to fail loudly rather than quietly run as the
wrong principal.

## Activation order

The DAG stays paused until every step before it is done.

1. **Mint the SP's OAuth secret** in the account console. It is created by hand, never by
   Terraform: the provider's service-principal-secret resource records the value in state.
2. **Create the Astro connection** `databricks_ballotready_loader` in astro-prod.
3. **Set the two Variables** above in astro-prod.
4. **Unpause** `load_ballotready_s3`.

The OAuth secret expires, so its renewal date belongs on the calendar with the HubSpot loader's.

## What the cutover does next

This DAG fills the landing tables; nothing reads them yet. A following PR points the three staging
models at `raw.ballotready`, unioning frozen Airbyte rows with landed ones and deduping on `id`.
Until that merges, the models stay on the frozen tables and a landing run changes nothing a user
sees.
