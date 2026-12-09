-- User-week model for Win product engagement (campaign sends + dashboard views).
-- Weekly analog of int__amplitude_win_activity. Weeks are UTC ISO-Monday-anchored,
-- so activity is bucketed by UTC week, not the user's local week.
with
    win_events as (
        select
            try_cast(user_id as bigint) as user_id,
            cast(date_trunc('week', event_time) as date) as week_start_date,
            event_type,
            event_time,
            event_properties:path::string as page_path,
            -- Distinguishes the three moments that share the Campaign Completed
            -- name; see is_outreach_activation_event.
            event_properties:method::string as outreach_method,
            -- Win or Serve. Only the events named since 2026-09-29 carry it.
            event_properties:product::string as outreach_product,
            -- Dedup key for the shared send terminal, which is once per committed
            -- payment rather than once per outreach. The completion event carries
            -- the same id as outreachCampaignId and fires seconds after the
            -- terminal, so the two collapse to one send. One-to-many sends only:
            -- door-knocking turfs share their campaign's anchor id, and each
            -- finished turf is its own completion.
            coalesce(
                event_properties:outreachid::string,
                case
                    when event_properties:fanout::string = 'one-to-many'
                    then event_properties:outreachcampaignid::string
                end
            ) as outreach_id,
            coalesce(
                try_cast(event_properties:recipientcount as bigint),
                try_cast(event_properties:votercontacts as bigint)
            ) as raw_recipient_count,
            case
                when raw_recipient_count > 100000
                then null
                when raw_recipient_count < 0
                then null
                else cast(raw_recipient_count as int)
            end as recipient_count
        from {{ ref("stg_amplitude__events") }}
        where
            try_cast(user_id as bigint) is not null
            -- The events the two Win metrics are built on, compiled from their
            -- anchored_on legs, so a leg added to a metric reaches this model
            -- without a second edit. Self-reported outreach is kept: the metric
            -- excludes it, but it is still the user working in the product.
            and (
                {{
                    is_dashboard_view_event(
                        "event_type", "event_properties:path::string"
                    )
                }}
                or {{
                    is_outreach_activation_event(
                        "event_type",
                        "event_properties:method::string",
                        "event_properties:product::string",
                        self_report=true,
                    )
                }}
            )
    ),

    send_commits as (
        select
            *,
            -- A lapsed robocall hold can be re-authorized and commits a second time
            -- under the same outreach id, days later and past Segment's dedup
            -- window. That is one send retried, so only the first commit counts.
            -- Legs that carry no outreach id cannot re-fire this way and always
            -- count; they must not be collapsed into a single null partition.
            case
                when outreach_id is null
                then true
                else
                    row_number() over (
                        partition by user_id, outreach_id order by event_time
                    )
                    = 1
            end as is_first_commit
        from win_events
    ),

    dashboard_view_flags as (
        select
            user_id,
            event_time,
            {{ dashboard_view_is_new("event_time", "user_id") }} as is_new_view
        from win_events
        where {{ is_dashboard_view_event("event_type", "page_path") }}
    ),

    dashboard_views_dedup as (
        select
            user_id,
            cast(date_trunc('week', event_time) as date) as week_start_date,
            count_if(is_new_view) as dashboard_views
        from dashboard_view_flags
        group by 1, 2
    ),

    final as (
        select
            we.user_id,
            we.week_start_date,
            date_add(we.week_start_date, 6) as week_end_date,

            -- Campaign activity
            count(
                case
                    when
                        {{
                            is_outreach_activation_event(
                                "event_type",
                                "outreach_method",
                                "outreach_product",
                                contact_legs=false,
                            )
                        }} and is_first_commit
                    then 1
                end
            ) as campaigns_sent,
            sum(
                case
                    when
                        {{
                            is_outreach_activation_event(
                                "event_type",
                                "outreach_method",
                                "outreach_product",
                                contact_legs=false,
                            )
                        }} and is_first_commit
                    then recipient_count
                end
            ) as recipient_count,
            min(
                case
                    when
                        {{
                            is_outreach_activation_event(
                                "event_type", "outreach_method", "outreach_product"
                            )
                        }} and is_first_commit
                    then event_time
                end
            ) as first_campaign_sent_at,
            max(
                case
                    when
                        {{
                            is_outreach_activation_event(
                                "event_type", "outreach_method", "outreach_product"
                            )
                        }} and is_first_commit
                    then event_time
                end
            ) as last_campaign_sent_at,

            -- Dashboard activity
            coalesce(max(dv.dashboard_views), 0) as dashboard_views,
            count(
                distinct case
                    when {{ is_dashboard_view_event("event_type", "page_path") }}
                    then date(event_time)
                end
            ) as dashboard_view_days,
            min(
                case
                    when {{ is_dashboard_view_event("event_type", "page_path") }}
                    then event_time
                end
            ) as first_dashboard_viewed_at,
            max(
                case
                    when {{ is_dashboard_view_event("event_type", "page_path") }}
                    then event_time
                end
            ) as last_dashboard_viewed_at,

            -- Combined activity summary
            count(*) as total_events,
            count(distinct date(event_time)) as activity_days,
            min(event_time) as first_activity_at,
            max(event_time) as last_activity_at
        from send_commits we
        left join
            dashboard_views_dedup dv
            on we.user_id = dv.user_id
            and we.week_start_date = dv.week_start_date
        group by we.user_id, we.week_start_date
    )

select *
from final
