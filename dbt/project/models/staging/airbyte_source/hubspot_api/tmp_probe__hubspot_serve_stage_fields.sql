-- TEMPORARY probe, not for merge: logs which booking links the Serve meetings
-- came through, so the Win to Serve link can be pinned by id. PR schemas read
-- empty under the protected view, so the run log carries the result.
-- depends_on: {{ ref("serve_pilot_funnel") }}
{% if execute %}
    {% set funnel_query %}
        select
            count_if(is_in_funnel) as in_funnel,
            count_if(is_pilot_eligible and not is_internal) as eligible,
            count_if(is_joined_before_pilot and not is_internal) as joined_before,
            count_if(is_cas_target and not is_internal) as cas_target_any_office,
            count_if(is_serve_founding_member and not is_internal) as founding,
            count_if(is_in_funnel and has_meeting_booked) as booked,
            count_if(is_in_funnel and has_meeting_attended) as attended,
            count_if(is_in_funnel and is_meeting_stalled) as stalled,
            count_if(is_in_funnel and meeting_booked_at is not null) as booked_with_meeting,
            count_if(is_in_funnel and serve_onboarded_status = 'Onboarded') as onboarded,
            count_if(is_in_funnel and panel_approved_at is not null) as panels,
            count_if(is_in_funnel and is_panel_complete) as complete,
            count_if(is_in_funnel and first_panel_send_at is not null) as outreach,
            count_if(is_in_funnel and is_panel_without_call) as panel_without_call
        from {{ ref("serve_pilot_funnel") }}
    {% endset %}
    {% set fr = run_query(funnel_query) %}
    {% for c in fr.column_names %}
        {% do log("FUNNEL|" ~ c ~ "|" ~ fr.rows[0][loop.index0], info=True) %}
    {% endfor %}
    {% set stage_query %}
        select current_stage, count(*) as n from {{ ref("serve_pilot_funnel") }}
        where is_in_funnel group by 1 order by 1
    {% endset %}
    {% for v in run_query(stage_query).rows %}
        {% do log("STAGE|" ~ v[0] ~ "|" ~ v[1], info=True) %}
    {% endfor %}
    {% set link_query %}
        select
            coalesce(cast(hs_meeting_created_from_link_id as string), 'none') as link_id,
            coalesce(hs_activity_type, 'none') as meeting_type,
            coalesce(hs_meeting_outcome, 'none') as outcome,
            count(*) as n,
            cast(min(hs_createdate) as date) as first_created,
            cast(max(hs_createdate) as date) as last_created
        from {{ source("hubspot", "meetings") }}
        where hs_activity_type in ('CaS - Win to Serve', 'CaS - Serve Recurring')
           or hs_meeting_outcome like 'SERVE - %'
           or cast(hs_meeting_created_from_link_id as string) in (
               select distinct cast(hs_meeting_created_from_link_id as string)
               from {{ source("hubspot", "meetings") }}
               where hs_activity_type = 'CaS - Win to Serve' or hs_meeting_outcome like 'SERVE - %'
           )
        group by 1, 2, 3
        order by 1, 4 desc
    {% endset %}
    {% for v in run_query(link_query).rows %}
        {% do log("PROBE|" ~ v | join("|"), info=True) %}
    {% endfor %}
{% endif %}

select 1 as probe
