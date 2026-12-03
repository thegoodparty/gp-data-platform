{{ config(materialized="ephemeral") }}

-- One row per submission, from the newest complete run only.
-- A run that died partway leaves the previous snapshot in force.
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
    {{
        log(
            "hubspot_companion feedback landings are absent; "
            ~ this.name
            ~ " emits an empty feedback submission set",
            info=True,
        )
    }}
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
        )

    select
        {% for name, _t in columns %}
            {{ _companion_expression(name) }} as {{ name }}{{ "," if not loop.last }}
        {% endfor %}
    from snapshot
{% else %}
    select
        {%- for name, column_type in columns %}
            cast(null as {{ column_type }}) as {{ name }}{{ "," if not loop.last }}
        {%- endfor %}
    where false
{% endif %}
