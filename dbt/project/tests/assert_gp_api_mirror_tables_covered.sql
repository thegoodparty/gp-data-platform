{#-
    Every table the gp-api CDC pipeline mirrors into raw.gp_api must be either
    a declared gp_api source (and so have a staging model) or listed below as
    out of scope, with a reason. New gp-api tables arrive with migrations and
    need no Databricks change, so this is how they get noticed. Warn, not
    error: a new table should not stop the prod build.
-#}
{{ config(severity="warn") }}

{%- set out_of_scope = {
    "_prisma_migrations": "Prisma's migration ledger",
    "deploy_backfill": "deploy-time backfill bookkeeping",
    "email_sweep_lease": "worker lease",
    "local_news_cache": "cache of third-party news results",
    "user_name_trim_audit": "one-off audit of a name cleanup",
    "vendor_mock_record": "test fixture for vendor mocks",
    "gp_api_cdc_event_log": "the pipeline's own event log",
} -%}

{%- set declared = [] -%}
{%- for node in graph.sources.values() if node.source_name == "gp_api" -%}
    {%- do declared.append(node.name | lower) -%}
{%- endfor -%}

select table_name
from raw.information_schema.tables
where
    table_schema = 'gp_api'
    -- The pipeline's staging and materialization tables. startswith() here
    -- drops every row on information_schema, so this uses LIKE.
    and table_name not like '!_!_%' escape '!'
    and table_name
    not in ('{{ (declared + (out_of_scope.keys() | list)) | join("', '") }}')
