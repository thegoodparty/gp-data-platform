-- Feedback submissions from the companion loader only. Name, columns and types stay:
-- two marts
-- read this model.
--
-- One row per submission, kept by submission id. The veto drops a submission when any
-- current
-- identifier is suppressed or any completed run saw one: `dsar_not_suppressed` lets a
-- null
-- identifier pass, so a per-row filter would leak through it.
{% set columns = hubspot_feedback_submission_columns() %}

with

    companion as (
        select {{ columns | map(attribute="0") | join(", ") }}, suppressed_in_any_run
        from {{ ref("stg_hubspot_companion__feedback_submissions") }}
    ),

    vetoed as (
        select submission_id
        from companion
        where
            not (
                {{ dsar_not_suppressed("contact_email", "email") }}
                and {{ dsar_not_suppressed("hs_contact_id", "hs_contact_id") }}
                and {{ hubspot_contact_not_suppressed("hs_contact_id") }}
            )
            or suppressed_in_any_run
        group by submission_id
    ),

    kept as (
        select companion.*
        from companion
        left anti join vetoed on companion.submission_id = vetoed.submission_id
    )

select
    {%- for name, _column_type in columns %}
        {{ name }}{{ "," if not loop.last }}
    {%- endfor %}
from kept
