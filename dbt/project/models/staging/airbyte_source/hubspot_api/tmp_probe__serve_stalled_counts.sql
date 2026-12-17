-- TEMPORARY probe, not for merge: logs the funnel's stalled counts, because PR
-- schemas read empty under the protected view.
{{ config(materialized="view") }}

{% set probe_sql %}
    select
        coalesce(latest_pilot_meeting_outcome, '(none)') as pilot_outcome,
        coalesce(serve_onboarded_status, '(none)') as onboarded,
        is_meeting_stalled,
        current_stage,
        count(*) as n
    from {{ ref("serve_pilot_funnel") }}
    where is_in_funnel
    group by all
{% endset %}

{% if execute %}
    {% for r in run_query(probe_sql).rows %}
        {% do log(
            "PROBE|"
            ~ r[0]
            ~ "|"
            ~ r[1]
            ~ "|"
            ~ r[2]
            ~ "|"
            ~ r[3]
            ~ "|"
            ~ r[4],
            info=True,
        ) %}
    {% endfor %}
{% endif %}

select 1 as ok
