-- One row per HubSpot feedback survey submission: the frozen Airbyte history unioned
-- with the
-- companion loader's snapshot, companion winning on overlap.
--
-- The model keeps its name, its columns and its types, because `pmf_survey_responses`
-- and
-- `win_user_satisfaction_responses` read it by name and nothing else reads those two.
-- Renaming it
-- would ripple into both marts and the DSAR macros for no gain.
--
-- **The DSAR veto is per submission id, across both copies, before the ranking.**
-- `dsar_not_suppressed`
-- lets a null identifier pass, which is correct for one table and wrong here: a
-- submission whose
-- companion copy has a blank email while its Airbyte copy matches the register would
-- be republished,
-- and filtering each branch separately has the same hole from the other side. So the
-- macros are
-- applied per id over the union, which changes the question from "is this row
-- suppressed" to "is any
-- copy of this submission suppressed".
--
-- The veto is a left anti join, never `not in`: a `not in` subquery that yields one
-- null returns no
-- rows at all, which would empty the model silently.
--
-- A submission deleted in HubSpot disappears from the companion snapshot but survives
-- here for as
-- long as the frozen table does. A post-Airbyte submission that HubSpot later stops
-- returning has no
-- frozen copy and disappears; that is a recorded behaviour change, not an oversight.
{%- set columns = hubspot_feedback_submission_columns() -%}

with

    airbyte_history as (
        select
            id as submission_id,
            properties:hs_survey_id::string as hs_survey_id,
            properties:hs_survey_name::string as survey_name,
            properties:hs_survey_type::string as survey_type,
            properties:hs_survey_channel::string as survey_channel,
            cast(
                properties:hs_submission_timestamp::string as timestamp
            ) as submitted_at,
            properties:hs_response_group::string as response_group,
            properties:hs_content::string as response_content,
            properties:hs_submission_url::string as submission_url,
            properties:hs_contact_id::string as hs_contact_id,
            properties:hs_contact_email_rollup::string as contact_email,
            properties:hs_contact_firstname::string as contact_first_name,
            properties:hs_contact_lastname::string as contact_last_name,
            properties:pmf_survey_4_options::string as pmf_response,
            properties:pmf_additional_feedback::string as pmf_additional_feedback,
            properties:user_satisfaction_rating::string as satisfaction_rating,
            cast(
                properties:user_satisfaction_stars::string as int
            ) as satisfaction_stars,
            properties:survey_additional_notes::string as survey_additional_notes,
            properties:user_research_opt_in::string as user_research_opt_in,
            properties:win_user_research_opt_in::string as win_user_research_opt_in,
            properties:feature_request::string as feature_request,
            cast(createdat as timestamp) as created_at,
            cast(updatedat as timestamp) as updated_at,
            _airbyte_extracted_at,
            1 as _rank
        from {{ source("airbyte_source", "hubspot_api_feedback_submissions") }}
    ),

    companion as (
        select {{ columns | map(attribute="0") | join(", ") }}, 0 as _rank
        from {{ ref("stg_hubspot_companion__feedback_submissions") }}
    ),

    unioned as (
        select *
        from companion
        union all
        select *
        from airbyte_history
    ),

    -- Per id, not per row: one suppressed copy suppresses the submission.
    vetoed as (
        select submission_id
        from unioned
        where
            not (
                {{ dsar_not_suppressed("contact_email", "email") }}
                and {{ dsar_not_suppressed("hs_contact_id", "hs_contact_id") }}
                and {{ hubspot_contact_not_suppressed("hs_contact_id") }}
            )
        group by submission_id
    ),

    ranked as (
        select unioned.*
        from unioned
        left anti join vetoed on unioned.submission_id = vetoed.submission_id
        qualify
            row_number() over (
                partition by submission_id order by _rank, _airbyte_extracted_at desc
            )
            = 1
    )

-- The published columns explicitly, so `_rank` never escapes.
select
    {%- for name, _column_type in columns %}
        {{ name }}{{ "," if not loop.last }}
    {%- endfor %}
from ranked
