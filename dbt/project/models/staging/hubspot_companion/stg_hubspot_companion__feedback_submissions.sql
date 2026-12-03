{{ config(materialized="ephemeral") }}

-- One row per submission from the newest complete run, so a run that died partway
-- leaves the
-- previous snapshot in force.
--
-- Ephemeral on purpose: this projects both copies of a submission before the per-id
-- veto, so a view
-- of it would expose the rows the veto hides.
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
        -- The companion expression for each shared (name, type) pair: the landing's
        -- flat columns,
        -- renamed to the published names the two marts already read.
        {%- for name, column_type in columns %}
            {%- set companion_expressions = {
                "submission_id": "record_id",
                "hs_survey_id": "hs_survey_id",
                "survey_name": "hs_survey_name",
                "survey_type": "hs_survey_type",
                "survey_channel": "hs_survey_channel",
                "submitted_at": "try_cast(hs_submission_timestamp as timestamp)",
                "response_group": "hs_response_group",
                "response_content": "hs_content",
                "submission_url": "hs_submission_url",
                "hs_contact_id": "hs_contact_id",
                "contact_email": "hs_contact_email_rollup",
                "contact_first_name": "hs_contact_firstname",
                "contact_last_name": "hs_contact_lastname",
                "pmf_response": "pmf_survey_4_options",
                "pmf_additional_feedback": "pmf_additional_feedback",
                "satisfaction_rating": "user_satisfaction_rating",
                "satisfaction_stars": "try_cast(user_satisfaction_stars as int)",
                "survey_additional_notes": "survey_additional_notes",
                "user_research_opt_in": "user_research_opt_in",
                "win_user_research_opt_in": "win_user_research_opt_in",
                "feature_request": "feature_request",
                "created_at": "try_cast(hs_created_at as timestamp)",
                "updated_at": "try_cast(hs_updated_at as timestamp)",
                "_airbyte_extracted_at": "extracted_at",
            } -%}
            {{ companion_expressions[name] }} as {{ name }}{{ "," if not loop.last }}
        {%- endfor %}
    from snapshot
{% else %}
    select
        {%- for name, column_type in columns %}
            cast(null as {{ column_type }}) as {{ name }}{{ "," if not loop.last }}
        {%- endfor %}
    where false
{% endif %}
