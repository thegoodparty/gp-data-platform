{{ config(materialized="ephemeral") }}

-- depends_on: {{ ref('stg_source_dsar__suppressed_identifiers') }}
-- One row per submission, from the newest complete run only.
-- A run that died partway leaves the previous snapshot in force.
--
-- `suppressed_in_any_run` is computed over every completed run, so an identifier that
-- a later snapshot drops cannot revive a submission it suppressed.
--
-- Ephemeral: it projects both copies before the veto, so a view would expose them.
{%- set landing = source("hubspot_companion", "companion_feedback_submissions") -%}
{%- set runs = source("hubspot_companion", "companion_feedback_submissions_runs") -%}
{%- set columns = hubspot_feedback_submission_columns() -%}
{%- set landed = (
    execute
    and adapter.get_relation(
        landing.database, landing.schema, landing.identifier
    )
    is not none
    and adapter.get_relation(runs.database, runs.schema, runs.identifier)
    is not none
) -%}
{%- if not landed and execute -%}
    {%- if companion_landing_must_exist() -%}
        {{
            exceptions.raise_compiler_error(
                companion_landing_missing_message(this.name, landing, runs)
            )
        }}
    {%- else -%}
        {{
            log(
                this.name
                ~ " emits an empty feedback submission set: the landing tables are absent",
                info=True,
            )
        }}
    {%- endif -%}
{%- endif -%}

{% if landed %}
    with
        complete_run as (
            select run_id
            from {{ runs }}
            qualify row_number() over (order by completed_at desc, run_id desc) = 1
        ),

        snapshot as (
            select landing_table.*
            from {{ landing }} as landing_table
            inner join complete_run on landing_table.run_id = complete_run.run_id
            qualify
                row_number() over (
                    partition by landing_table.record_id
                    order by landing_table.loaded_at desc
                )
                = 1
        ),

        -- Every completed run, so the veto sees an identifier a later snapshot dropped.
        completed as (
            select
                landing_table.record_id,
                landing_table.hs_contact_id,
                landing_table.hs_contact_email_rollup
            from {{ landing }} as landing_table
            inner join {{ runs }} as runs on landing_table.run_id = runs.run_id
        ),

        suppressed_anywhere as (
            select distinct record_id
            from completed
            where
                not (
                    {{ dsar_not_suppressed("hs_contact_email_rollup", "email") }}
                    and {{ dsar_not_suppressed("hs_contact_id", "hs_contact_id") }}
                    and {{ hubspot_contact_not_suppressed("hs_contact_id") }}
                )
        )

    select
        {% for name, _t in columns %}
            {{ _companion_expression(name) }} as {{ name }},
        {% endfor %}
        snapshot.record_id
        in (select record_id from suppressed_anywhere) as suppressed_in_any_run
    from snapshot
{% else %}
    select
        {%- for name, column_type in columns %}
            cast(null as {{ column_type }}) as {{ name }},
        {%- endfor %}
        cast(null as boolean) as suppressed_in_any_run
    where false
{% endif %}
