# HubSpot companion loaders

Two DAGs that land into `raw.hubspot` what Databricks Lakeflow Connect cannot: the HubSpot
Office Holder custom object, and each activity's contact links. They run as the loader's own
Service Principal, `sp_hubspot_loader`, and never as the shared `airflow` principal.

| DAG | Lands | Cadence |
|---|---|---|
| `extract_hubspot_companion` | `companion_activity_contact_associations` | 11:30 and 23:30 UTC |
| `extract_hubspot_office_holders` | `companion_office_holders` and `companion_office_holders_runs` | 11:45 and 23:45 UTC |
| `extract_hubspot_companion_full_sweep` | nothing: triggers the first DAG with `full_sweep=True` | Sunday 14:00 UTC |

All three deploy `is_paused_upon_creation=True`. **Unpausing is the activation step**, and it
comes last in the sequence below.

## Identity

`sp_hubspot_loader` is a member of the account-level group `hubspot_ingestor`, which holds:

- `USE_CATALOG` on `raw`, and nothing else at catalog level, so it reaches no other raw schema.
- `USE_SCHEMA` and `CREATE_TABLE` on `raw.hubspot`. The loader creates its own landing tables
  and therefore owns them, so it needs no grant on them afterwards.
- `CAN_USE` on the Starter warehouse.

It is deliberately **not** a member of `ingestor`, which writes every raw schema.

Separately from those grants, and worth not confusing with them: **`sp_hubspot_loader` owns
`calls`, `meetings`, `notes` and `tasks`**, the four tables the worklist query reads. The Lakeflow
pipeline runs as that principal, so it publishes those tables as their owner and reads them as
owner rather than through a `SELECT` grant. There is no table grant on them to hold, lose or
rebuild. Contacts, companies, owners and emails stay out of reach. A rebuild that changes who the
pipeline runs as is what would move ownership; nothing else does.

The loader does **not** create `raw.hubspot`. That schema is owned by `hubspot_ingestor` and
managed in `gp-terraform-dataplatform`, and the loader's principal holds no `CREATE_SCHEMA` on `raw`, so
each run checks `system.information_schema.schemata` and only issues `CREATE SCHEMA` when the
schema is absent. In production it never is.

## Variables and connections

Set in **astro-prod only**: there is no dev loader principal yet, so an unset Variable fails
the run rather than borrowing the shared connection.

| Name | Kind | Value |
|---|---|---|
| `hubspot_companion_databricks_conn_id` | Variable | `databricks_hubspot_loader` |
| `databricks_hubspot_loader` | Connection (Databricks) | host, the Starter warehouse `http_path` in `extra`, `login` the SP's client id, `password` the SP's OAuth secret |
| `hubspot_companion_landing_schema` | Variable | `raw.hubspot` |
| `hubspot_companion_activity_source` | Variable | `raw.hubspot` |
| `hubspot_companion_loader_token` | Variable | the HubSpot read-only loader key |

**`hubspot_companion_databricks_conn_id` has no fallback** to the shared `databricks_conn_id`.
That Variable resolves to the `airflow` Service Principal, which runs every other DAG and must
not hold a raw writer role, so a missing loader Variable has to fail loudly rather than
quietly run as the wrong principal.

## Activation order

The DAGs stay paused until every step before them is done.

1. **Merge and Deploy** the Terraform that creates `sp_hubspot_loader`, the `hubspot_ingestor`
   group, its grants and the `raw.hubspot` import.
2. **Mint the SP's OAuth secret** in the account console. It is created by hand, never by
   Terraform: the provider's service-principal-secret resource records the value in state.
3. **Create the Astro connection** `databricks_hubspot_loader` in astro-prod.
4. **Set the three Variables** above in astro-prod.
5. **Unpause** the three DAGs.

## Cadence, and why the full sweep exists

`extract_hubspot_companion` is incremental on each activity's own `hs_lastmodifieddate`, and
adding or removing a contact link does not move that timestamp. Without a periodic re-read, a
removed link would survive forever and a link added to an old activity would never be seen.
`extract_hubspot_companion_full_sweep` triggers it weekly with `full_sweep=True`, which bounds
that staleness to a week at the cost of one pass over the worklist.

The two incremental slots sit after the Lakeflow pipeline's 11:00 and 23:00 runs and before the
12:02 and 00:02 dbt builds, so dbt reads each cycle's own snapshot.

**The weekly sweep runs at 14:00, after that day's 12:02 build.** `extract_hubspot_companion` is
capped at one active run, so a sweep started at 11:00 would occupy the only slot and queue the
11:30 incremental that the build depends on. At 14:00 the incremental is unaffected, and the
sweep's results reach dbt at the next 00:02 build.

`extract_hubspot_office_holders` sweeps the whole object every run instead, because the app
upserts a record before creating its links, so a cursor would never revisit a record whose
links changed.

### Restarting a sweep

A sweep resumes: it starts at the furthest `(source_changed_at, activity_id)` its **own
`dag_run_id`** has already landed, so a killed try costs a page rather than the whole pass, and
the job's `retries` make progress instead of repeating.

The consequence for an operator: **clearing a completed sweep's task resumes it, it does not
restart it.** Airflow keeps the same run id on a clear, so the resume lookup finds that run's
last landed pair and the attempt begins there, which on a finished sweep is the end. To re-read
everything, trigger a **fresh** `full_sweep=True` run rather than clearing the old one: a new run
id has nothing landed under it and starts from the top.

This matters because a sweep exists to catch link changes that do not move
`hs_lastmodifieddate`. A clear that silently resumed an empty tail would look like a successful
sweep that refreshed nothing.
