{{ config(materialized="table", tags=["temporary-parity-audit"]) }}

-- TEMPORARY. Aggregates only, and it is dropped before PR 2 is marked ready.
--
-- The parity check has nowhere else to run. The companion projection is ephemeral, so
-- it is not a
-- relation anyone can query, and the two raw inputs are readable only by the dbt
-- build. So this model
-- computes every number the cutover check needs as an aggregate and nothing else: no
-- submission id,
-- no response text, no email reaches it. That is what makes it safe to leave in a CI
-- schema for the
-- length of a PR.
--
-- `completed_runs` is the precondition. Zero means the loader has not landed a
-- snapshot, and every
-- other number here is meaningless; the reviewer reads that column first rather than
-- trusting that a
-- green build means the comparison happened.
--
-- Stage 1 compares the two **pre-union** inputs, not the merged output: comparing the
-- merged result
-- against Airbyte would count a missing companion row as agreement whenever Airbyte
-- supplies it,
-- which is the difference between "the union is consistent" and "the loader fetched
-- everything".
{%- set landing = source("hubspot_companion", "companion_feedback_submissions") -%}
{%- set runs = source("hubspot_companion", "companion_feedback_submissions_runs") -%}
{%- set columns = hubspot_feedback_submission_columns() -%}

with

    run_state as (
        select
            count(distinct run_id) as completed_runs,
            max(completed_at) as newest_completion,
            sum(record_count) as reported_records
        from {{ runs }}
    ),

    companion_all as (select * from {{ landing }}),

    -- The frozen window: everything created before Airbyte stopped, 2026-11-17.
    airbyte_history as (
        select
            id as submission_id,
            properties:hs_survey_id::string as hs_survey_id,
            properties:hs_survey_name::string as survey_name,
            properties:hs_survey_type::string as survey_type,
            properties:hs_survey_channel::string as survey_channel,
            properties:hs_response_group::string as response_group,
            properties:hs_content::string as response_content,
            properties:hs_submission_url::string as submission_url,
            properties:hs_contact_id::string as hs_contact_id,
            properties:hs_contact_email_rollup::string as contact_email,
            properties:hs_contact_firstname::string as contact_first_name,
            properties:hs_contact_lastname::string as contact_last_name,
            properties:pmf_survey_4_options::string as pmf_response,
            properties:user_satisfaction_stars::string as satisfaction_stars,
            properties:hs_createdate::string as unused_createdate,
            properties:pmf_score::string as pmf_score,
            cast(createdat as timestamp) as created_at,
            cast(updatedat as timestamp) as updated_at
        from {{ source("airbyte_source", "hubspot_api_feedback_submissions") }}
        where cast(createdat as timestamp) < timestamp '2026-11-17'
    ),

    companion as (
        select
            record_id as submission_id,
            hs_survey_id,
            hs_survey_name as survey_name,
            hs_survey_type as survey_type,
            hs_survey_channel as survey_channel,
            hs_response_group as response_group,
            hs_content as response_content,
            hs_submission_url as submission_url,
            hs_contact_id,
            hs_contact_email_rollup as contact_email,
            hs_contact_firstname as contact_first_name,
            hs_contact_lastname as contact_last_name,
            pmf_survey_4_options as pmf_response,
            user_satisfaction_stars as satisfaction_stars,
            hs_createdate as unused_createdate,
            pmf_score,
            try_cast(hs_created_at as timestamp) as created_at,
            try_cast(hs_updated_at as timestamp) as updated_at
        from companion_all
    ),

    joined as (
        select
            a.submission_id as airbyte_id,
            c.submission_id as companion_id,
            {%- for name, _t in columns if name != "submission_id" %}
                a.{{ name }} as a_{{ name }}, c.{{ name }} as c_{{ name }},
            {%- endfor %}
            a.unused_createdate as a_unused_createdate,
            c.unused_createdate as c_unused_createdate,
            a.pmf_score as a_pmf_score,
            c.pmf_score as c_pmf_score
        from airbyte_history a
        full outer join companion c on a.submission_id = c.submission_id
    )

select
    -- The precondition, first because it is the first thing to read.
    r.completed_runs,
    r.newest_completion,
    (select count(*) from companion_all) as companion_rows,
    r.reported_records,

    -- Side-only and both counts.
    count_if(airbyte_id is not null and companion_id is not null) as in_both,
    count_if(airbyte_id is not null and companion_id is null) as airbyte_only,
    count_if(airbyte_id is null and companion_id is not null) as companion_only,

    -- Per-column mismatch and null-on-one-side counts, null-safe: a null on both
    -- sides is not a
    -- mismatch, a null on one side is.
    {%- for name, _t in columns if name != "submission_id" %}
        count_if(
            a_{{ name }} is distinct from c_{{ name }}
            and not (a_{{ name }} is null and c_{{ name }} is null)
        ) as mismatch_{{ name }},
        count_if(
            (a_{{ name }} is null) != (c_{{ name }} is null)
        ) as null_one_side_{{ name }},
    {%- endfor %}
    count_if(
        a_unused_createdate is distinct from c_unused_createdate
        and not (a_unused_createdate is null and c_unused_createdate is null)
    ) as mismatch_hs_createdate,
    count_if(
        (a_unused_createdate is null) != (c_unused_createdate is null)
    ) as null_one_side_hs_createdate,
    count_if(
        a_pmf_score is distinct from c_pmf_score
        and not (a_pmf_score is null and c_pmf_score is null)
    ) as mismatch_pmf_score,

    -- The value distribution, which counts cannot make: the PMF score depends on
    -- exact option labels,
    -- so a relabelled option keeps every count identical while moving the score.
    count_if(a_pmf_response = 'Option 1') as airbyte_option_1,
    count_if(c_pmf_response = 'Option 1') as companion_option_1,
    count_if(a_pmf_response = 'Option 2') as airbyte_option_2,
    count_if(c_pmf_response = 'Option 2') as companion_option_2,
    count_if(a_pmf_response = 'Not disappointed') as airbyte_not_disappointed,
    count_if(c_pmf_response = 'Not disappointed') as companion_not_disappointed
from joined
cross join run_state r
group by r.completed_runs, r.newest_completion, r.reported_records
