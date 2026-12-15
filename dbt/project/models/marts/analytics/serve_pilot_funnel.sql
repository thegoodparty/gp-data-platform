-- A table, not a view: the panel leg reads gp-api Postgres live through
-- federation (those tables are not in the Airbyte load yet), so a view would
-- query production on every dashboard load.
{{ config(materialized="table") }}

-- Stages 1-3 come from HubSpot, which holds only each contact's current value, so
-- they carry no date. The product stages keep the date each was first reached.
with
    offices as (select * from {{ ref("int__serve_office_start") }}),

    office_terms as (
        select id as elected_office_id, term_end_date
        from {{ ref("stg_airbyte_source__gp_api_db_elected_office") }}
    ),

    journey as (
        select user_id, hubspot_contact_id, is_cas_supported
        from {{ ref("user_journey") }}
    ),

    contacts as (
        select
            cast(id as string) as hubspot_contact_id,
            serve_founding_member_opt_in,
            serve_meeting_booked,
            serve_meeting_attended
        from {{ ref("stg_hubspot__contacts") }}
    ),

    panels as (
        select id as panel_id, organization_slug, status, approved_at, ready_at
        from {{ source("gp_api_pg", "managed_civic_panel") }}
    ),

    panel_full as (
        select enrollment_id as panel_id, created_at as full_at
        from {{ source("gp_api_pg", "managed_panel_milestone") }}
        where milestone = 'full'
    ),

    panel_waves as (
        select
            enrollment_id as panel_id,
            max(wave) filter (where sent_at is not null) as waves_sent,
            min(sent_at) as first_wave_sent_at
        from {{ source("gp_api_pg", "managed_panel_wave") }}
        group by enrollment_id
    ),

    panel_lists as (
        select voter_file_filter_id
        from {{ ref("stg_airbyte_source__gp_api_db_voter_file_filter") }}
        where is_civic_panel_member
    ),

    -- An office's own sends. GoodParty's invite waves and thank-you text are
    -- excluded: they build the panel and are not the official reaching it.
    office_sends as (
        select
            id as outreach_id,
            organization_slug,
            voter_file_filter_id,
            report_back_for_outreach_id,
            coalesce(`date`, createdat) as sent_at
        from {{ ref("stg_airbyte_source__gp_api_db_outreach") }}
        where
            organization_slug is not null
            and campaignid is null
            and outreach_type in ('text', 'poll')
            and status in ('in_progress', 'completed')
            and managed_panel_wave_id is null
            and managed_panel_confirmation_for_id is null
    ),

    panel_asks as (
        select s.outreach_id, s.organization_slug, s.sent_at
        from office_sends as s
        inner join panel_lists as l on l.voter_file_filter_id = s.voter_file_filter_id
        where s.report_back_for_outreach_id is null
    ),

    -- A loop is one panel ask closed by a report back to the people it asked.
    -- Counting loops, not sends, keeps a second reply from reading as a new ask.
    loops as (
        select a.organization_slug, a.outreach_id, min(r.sent_at) as reported_back_at
        from panel_asks as a
        inner join office_sends as r on r.report_back_for_outreach_id = a.outreach_id
        group by a.organization_slug, a.outreach_id
    ),

    asks_by_office as (
        select
            organization_slug,
            min(sent_at) as first_panel_send_at,
            count(*) as panel_sends
        from panel_asks
        group by organization_slug
    ),

    loops_by_office as (
        select
            organization_slug,
            count(*) as completed_loops,
            min(reported_back_at) as first_report_back_at,
            try_element_at(
                array_sort(collect_list(reported_back_at)), 2
            ) as second_report_back_at
        from loops
        group by organization_slug
    )

select
    o.elected_office_id,
    o.organization_slug,
    o.user_id,
    j.hubspot_contact_id,
    o.serve_start_status,
    o.serve_started_at,

    -- Stage 1: eligible for the pilot
    t.term_end_date is null or t.term_end_date >= current_date() as is_sitting,
    coalesce(j.is_cas_supported, false) as is_cas_supported,
    coalesce(c.serve_founding_member_opt_in, false) as is_serve_founding_member,
    is_sitting and coalesce(j.is_cas_supported, false) as is_pilot_eligible,

    -- Stages 2-3: the CaS call. Raw values are kept until the property's
    -- options are confirmed; the flags read the common yes spellings.
    c.serve_meeting_booked,
    c.serve_meeting_attended,
    coalesce(
        lower(c.serve_meeting_booked) in ('yes', 'true'), false
    ) as has_meeting_booked,
    coalesce(
        lower(c.serve_meeting_attended) in ('yes', 'true'), false
    ) as has_meeting_attended,

    -- Stage 4: panel set up
    p.approved_at as panel_approved_at,
    p.status as panel_status,
    -- An official can approve a panel without ever having the call.
    p.approved_at is not null and not has_meeting_attended as is_panel_without_call,

    -- Stage 5: panel waves and completion
    coalesce(w.waves_sent, 0) as panel_waves_sent,
    w.first_wave_sent_at as panel_first_invite_sent_at,
    coalesce(p.ready_at, f.full_at) as panel_completed_at,
    coalesce(p.status in ('ready', 'exhausted'), false) as is_panel_complete,

    -- Stage 6: the official's own outreach to the panel
    a.first_panel_send_at,
    coalesce(a.panel_sends, 0) as panel_sends,

    -- Stages 7-8: report back, then a repeat loop
    l.first_report_back_at,
    l.second_report_back_at,
    coalesce(l.completed_loops, 0) as completed_loops,

    -- Some officials built a panel before the pilot started and so never pass
    -- the eligibility stage. They belong in the funnel from stage 4 on.
    not is_pilot_eligible
    and (
        p.approved_at is not null or a.first_panel_send_at is not null
    ) as is_joined_before_pilot,
    is_pilot_eligible or is_joined_before_pilot as is_in_funnel

from offices as o
left join office_terms as t on t.elected_office_id = o.elected_office_id
left join journey as j on j.user_id = o.user_id
left join contacts as c on c.hubspot_contact_id = j.hubspot_contact_id
left join panels as p on p.organization_slug = o.organization_slug
left join panel_full as f on f.panel_id = p.panel_id
left join panel_waves as w on w.panel_id = p.panel_id
left join asks_by_office as a on a.organization_slug = o.organization_slug
left join loops_by_office as l on l.organization_slug = o.organization_slug
