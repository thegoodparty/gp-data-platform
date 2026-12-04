# BallotReady S3 loader

`load_ballotready_s3` lands BallotReady's weekly S3 CSV exports in `raw.ballotready`, one task per
stream. It runs as the loader's own Service Principal, `sp_ballotready_loader`, and never as the
shared `airflow` principal.

Monday 10:00 UTC (`0 10 * * 1`). All three files had landed by 09:03 UTC on each of the last twelve
Mondays, so the hour of slack is real.

## Identity and grants

`sp_ballotready_loader` is a member of the group `ballotready_ingestor`, which holds:

- `USE_CATALOG` on `raw`, and nothing else at catalog level.
- `USE_SCHEMA` and `CREATE_TABLE` on `raw.ballotready`. The loader creates its own landing tables,
  so it owns them and needs no grant on them afterwards.
- `READ_FILES` on the `ballotready_s3` external location, which is read-only.
- `CAN_USE` on the Starter warehouse.

`raw.ballotready`, the external location and every grant above come from
`gp-terraform-dataplatform`. The loader issues `CREATE TABLE IF NOT EXISTS` rather than having
Terraform declare the tables, so a table's shape stays beside the statements that fill it.

## Variables and connections

Set in **astro-prod only**. There is no dev loader principal, so an unset Variable fails the run
rather than borrowing the shared connection.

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

   The secret must carry **the same scope families the `databricks_scopes` Variable lists**, each
   at its full option: where that Variable asks for `sql`, grant all three (Read, Restricted
   query, Write). The console defaults the non-sql families to read-only, so a secret minted
   through the UI without changing them is refused at login with `Scopes ... are not assigned to
   the client` on every task. The Variable is the source of truth for which families are needed;
   do not work from a copy of it here.

   The dry run builds statements and never connects, so **the first real run is the first check
   that the secret works**. Expect the run to fail at login, not at a statement, if it does not.

2. **Create the Astro connection** `databricks_ballotready_loader` in astro-prod.
3. **Set the two Variables** above in astro-prod.
4. **Unpause** `load_ballotready_s3`.

The OAuth secret expires, so its renewal date belongs on the calendar with the HubSpot loader's.

## What the load does

`COPY INTO` reads `s3://goodparty-ballotready` through the Unity Catalog storage credential, so
neither the data nor an S3 credential passes through Airflow. A file it has already loaded is
skipped, so a re-run loads nothing, a retry after a partial failure is safe, and there is no
listing task, watermark or anti-join.

The weekly statement carries `modifiedAfter` at the 2026-11-16 freeze instant, a literal. Every
later Monday is newer, so nothing is skipped, and the files Airbyte already landed stay out. A
re-delivery of an old vintage with an old modification time would be skipped; that is the trade for
needing no per-run state.

Ten older files between 2025-07 and 2026-11 are missing from Airbyte's tables. Each stream's
one-time statements catch up its own and no-op after the first run, and they run after the weekly
statement so a bad older file cannot block the Monday load. Office holders needs three of them
because its nine files carry three header shapes; a column a shape lacks is projected as a typed
`NULL`, since the table has it and `FAILFAST` rejects a row whose field count disagrees.

Every statement sets `multiLine`, `escape = '"'` and `mode = 'FAILFAST'`. The exports hold quoted
newlines and doubled quotes, which COPY INTO's CSV defaults split and mangle without reporting a
corrupt file.

## What the cutover does next

Nothing reads the landing tables yet. A following PR points the three staging models at
`raw.ballotready`, unioning frozen Airbyte rows with landed ones and deduping on `id`.
