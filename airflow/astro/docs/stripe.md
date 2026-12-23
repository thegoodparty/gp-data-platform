# Stripe loader

`extract_stripe` lands Stripe's payment and billing objects in `raw.stripe`, one task per stream. It
replaces Airbyte's Stripe sync, which stopped on 2026-11-16. It runs as the loader's own Service
Principal, `sp_stripe_loader`, and never as the shared `airflow` principal.

Daily at 22:00 UTC (`0 22 * * *`), after the day's Stripe activity and before the 00:02 dbt build.

## What the load does

A full re-list of every stream on every run, paged `limit=100` with `starting_after` until
`has_more` is false, at `Stripe-Version 2022-11-15` (the version the Airbyte connector pinned, and
the one every field set was read at). The stream set and per-stream column lists reproduce the
frozen `airbyte_source_finance.stripe_api_*` tables, with Airbyte's synthetic `updated` column
synthesized the same way: the record's own `updated`, else its `created`, else the read time.
`customer_balance_transactions` lands `updated` as null, because the connector stripped it.

Each stream table is append-only snapshot rows keyed on the Airflow attempt:

- `run_id`: `dag_run_id.try_number`, so a retry cannot land a second copy under the same attempt.
- `extracted_at`: when the attempt started reading the stream.
- `payload_hash`: digest of the business columns, so an unchanged re-list lands nothing.
- `loaded_at`: server-set.

A row lands only when its hash differs from the newest row for that id among completed attempts, so
a steady-state run lands zero rows and a first run lands everything. `stripe_stream_runs` holds one
completion marker per (attempt, stream), written after that stream's last row, with `record_count`
(the re-list's objects) and `rows_landed` (new or changed rows). dbt reads only attempts that have a
marker, so an attempt that dies partway leaves the previous slice in force.

Child streams are listed per parent: `invoice_line_items` under each invoice's `/lines`,
`subscription_items` by `subscription` param, `customer_balance_transactions` per customer (a 404 on
a deleted customer is skipped, as the connector did), `application_fees_refunds` per application
fee and `transfer_reversals` per transfer. The parent's keys are stamped onto the child row as the
connector did (`invoice_id`, `invoice_created`, `invoice_updated`, `subscription_updated`, `fee`,
`customer`, `transfer`).

`is_deleted` is the one column a re-list cannot reproduce: Stripe omits deleted objects from list
responses, and Airbyte only set the flag from deletion events. The loader therefore writes a
tombstone when an id a previous completed attempt landed is absent from the re-list: the last known
row with `is_deleted = true`. Already-tombstoned ids are excluded from the guard below and are not
rewritten. A stream without an `is_deleted` column lands no tombstone.

The loader only reads `raw.stripe`, so it cannot see ids that exist only in the frozen Airbyte
tables. The dbt macro covers those: a frozen-only id that never landed is marked deleted, because
it was deleted between the 2026-11-16 freeze and the first loader run, but only when the landed
live ids for the stream cover at least half the frozen live ids and at least one live id landed.
That share check is what keeps a too-small first listing (test mode, wrong account) from marking
the whole frozen history deleted. Before any landing the frozen rows come back exactly as Airbyte
left them.

A re-list is only trusted to tombstone when it looks complete. If a stream has landed live ids and
the re-list returned zero records, or, once five or more ids are missing, more than half of them,
the task raises and writes no marker, so the previous snapshot stays readable. On a first run the
loader has no landed history, so it writes no tombstones at all and the macro's share check below
is what protects the frozen rows from an empty or too-small first listing.

The dbt macro takes the newest row per id (by `extracted_at`, then `loaded_at`, then hash), so the
`is_deleted` on that row wins: a later live re-list clears an earlier tombstone instead of leaving
the id stuck deleted. The frozen Airbyte rows are older than every landed row, so a frozen
`is_deleted = true` holds until a landed row for that id arrives.

The API key is read at runtime from the `stripe_api_key` Variable and never logged; request errors
redact it. 429 and 5xx are retried with `Retry-After` or exponential backoff up to 5 attempts.

## Identity and grants

`sp_stripe_loader` is a member of the account-level group `stripe_ingestor`, which holds:

- `USE_CATALOG` on `raw`, and nothing else at catalog level, so it reaches no other raw schema.
- `USE_SCHEMA` and `CREATE_TABLE` on `raw.stripe`. The loader creates its 22 stream tables and the
  `stripe_stream_runs` marker table, and therefore owns them.
- `CAN_USE` on the Starter warehouse.

It is deliberately **not** a member of `ingestor`, which writes every raw schema.

`raw.stripe`, the group, the loader principal and every grant above come from
`gp-terraform-dataplatform` (`raw_sources.tf`). The loader issues `CREATE TABLE IF NOT EXISTS`
rather than having Terraform declare the tables, so a table's shape stays beside the statements
that fill it. It checks `system.information_schema.schemata` and issues `CREATE SCHEMA` only when
the schema is absent. In production `raw.stripe` already exists and `sp_stripe_loader` holds no
`CREATE_SCHEMA` on `raw`, so that path never runs there; on astro-dev `airflow_dev` holds it on
`dev`, so a rehearsal can create its own `dev.raw_stripe`. A schema the loader cannot create or
see still raises rather than being silently skipped.

## Variables and connections

Set in **astro-prod only**. There is no dev loader principal, so an unset Variable fails the run
rather than borrowing the shared connection.

| Name | Kind | Value |
|---|---|---|
| `stripe_databricks_conn_id` | Variable | `databricks_stripe_loader` |
| `databricks_stripe_loader` | Connection (Databricks) | host, the Starter warehouse `http_path` in `extra`, `login` the SP's client id, `password` the SP's OAuth secret |
| `stripe_landing_schema` | Variable | `raw.stripe` |
| `stripe_api_key` | Variable | the Stripe restricted key, read-only on the 22 streams |

**`stripe_databricks_conn_id` has no fallback** to the shared `databricks_conn_id`. That Variable
resolves to the `airflow` Service Principal, which runs every other DAG and must not hold a raw
writer role, so a missing loader Variable has to fail loudly rather than quietly run as the wrong
principal.

`stripe_landing_schema` mirrors the dbt var `stripe_landing_schema` in `dbt_project.yml`; pointing
one elsewhere would land rows where the dbt source never looks.

## Activation order

The DAG stays paused until every step before it is done.

1. **Merge and Deploy** the Terraform that creates `sp_stripe_loader`, the `stripe_ingestor` group,
   its grants and `raw.stripe`.
2. **Mint the SP's OAuth secret** in the account console. It is created by hand, never by
   Terraform: the provider's service-principal-secret resource records the value in state.
3. **Create the Astro connection** `databricks_stripe_loader` in astro-prod.
4. **Set the three Variables** above in astro-prod.
5. **Run the DAG once** with `dry_run=true` to confirm the key reads all 22 streams, then unpause.
   The first real run creates `raw.stripe`'s tables and lands the full universe.
6. The dbt `stripe` source reads `raw.stripe`; its staging models union the frozen
   `airbyte_source_finance.stripe_api_*` tables with the landed rows and dedupe on `id`. The
   cutover can merge before this run: until the landing tables exist the staging macro logs the
   missing relation and serves the frozen rows alone, so no build fails on a paused DAG.

The OAuth secret expires, so its renewal date belongs on the calendar with the HubSpot loader's.

## Manual runs

Params:

- `streams`: restrict the run to named streams (e.g. `["charges", "subscriptions"]`). An unknown
  name raises rather than reporting a green run that landed nothing. Empty lands all 22.
- `dry_run`: re-list and log the record count; open no connection and write nothing.

Operational notes:

- One task per stream means a single stream's failure retries alone; the rest of the run lands.
  `max_active_runs=1` keeps two runs from racing the same tables.
- The frozen `airbyte_source_finance.stripe_api_*` tables keep their historical rows and are still
  read by staging; dropping them is a separate change. Their freshness is disabled so they do not
  warn forever.
- Freshness is checked per stream on `stripe_stream_runs`, through 22 `stripe_stream_runs_<stream>`
  source entries that share the marker table with a `stream = '<name>'` filter. A stream table's
  newest `extracted_at` only moves when a row changed, so a steady-state re-list that lands nothing
  would look stale; the marker moves on every completed attempt.
- The DSAR sweep probes `raw.stripe.customers` beside the frozen copy, reading all rows rather than
  only the newest snapshot.
