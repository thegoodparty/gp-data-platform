{{ config(materialized="table", tags=["temporary-parity-audit"]) }}

-- TEMPORARY, and dropped before the cutover PR is marked ready. Aggregates only: no
-- id, no response
-- text, no email reaches it, which is why it can sit in a CI schema for the length of
-- a PR.
--
-- `completed_runs` is the precondition, read first: zero means the loader has landed
-- nothing and every
-- other number here is meaningless. The comparison is the two pre-union inputs,
-- because comparing the
-- merged output against Airbyte would count a missing companion row as agreement.
{% set landing = source("hubspot_companion", "companion_feedback_submissions") %}
{% set runs = source("hubspot_companion", "companion_feedback_submissions_runs") %}
{% set columns = hubspot_feedback_submission_columns() %}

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
    frozen_airbyte as (
        select
            {%- for name, _t in audit_columns() %}
                {{ _airbyte_expression(name) }} as {{ name }}{{ "," if not loop.last }}
            {%- endfor %}
        from {{ source("airbyte_source", "hubspot_api_feedback_submissions") }}
        where cast(createdat as timestamp) < timestamp '2026-11-17'
    ),

    companion as (
        select
            {%- for name, _t in audit_columns() %}
                {{ _companion_expression(name) }}
                as {{ name }}{{ "," if not loop.last }}
            {%- endfor %}
        from companion_all
    ),

    joined as (
        select
            a.submission_id as airbyte_id,
            c.submission_id as companion_id,
            {%- for name, _t in audit_columns() %}
                a.{{ name }} as a_{{ name }}, c.{{ name }} as c_{{ name }},
            {%- endfor %}
            a.pmf_score as a_pmf_score,
            c.pmf_score as c_pmf_score
        from frozen_airbyte a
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
        a_hs_createdate_property is distinct from c_hs_createdate_property
        and not (a_hs_createdate_property is null and c_hs_createdate_property is null)
    ) as mismatch_hs_createdate,
    count_if(
        (a_hs_createdate_property is null) != (c_hs_createdate_property is null)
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
