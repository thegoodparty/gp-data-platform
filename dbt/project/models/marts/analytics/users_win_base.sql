{{ config(materialized="table") }}

/*
    mart_analytics.users_win_base

    Unified user-grain view for product metrics.
    Source: mart_civics.users + mart_civics.campaigns
           + int__amplitude_user_milestones.

    Metric definitions in this model:
    - is_pro: user has at least one pro campaign.
    - is_onboarded: US registration with first dashboard view from registration
      time through 14 days. Use with is_post_amplitude_registration and
      registration_country = 'United States' for Amplitude-era denominators.
    - is_active_candidate_7d: user viewed candidate dashboard in trailing 7 days.
    - is_active_candidate_30d: trailing-30-day window (canonical Active Candidates OKR).
    - is_active_candidate_90d: trailing-90-day window.
    - is_activated: user has reached voters through the product at least once
      (an outreach campaign, a door knocked or a call logged).
    - has_completed_onboarding_flow: supplemental onboarding_complete flag.
*/
with

    users as (
        select * from {{ ref("goodparty_data_catalog", "users") }} where is_win_user
    ),
    milestones as (select * from {{ ref("int__amplitude_user_milestones") }}),
    product_activity as (
        select
            user_id,
            product_output_at,
            has_product_output,
            free_product_output_at,
            has_free_product_output
        from {{ ref("int__user_product_activity") }}
    ),

    campaign_elections as (
        -- Filters out-of-range election_date sentinels (e.g. year 19999) from
        -- source data so downstream consumers never see garbage.
        select
            user_id,
            min(
                case when election_date >= current_date then election_date end
            ) as next_election_date,
            max(
                case when election_date < current_date then election_date end
            ) as last_election_date
        from {{ ref("goodparty_data_catalog", "campaigns") }}
        where
            not is_demo
            and is_latest_version
            and election_date between '2000-01-01' and '2050-12-31'
        group by user_id
    ),

    final as (
        select
            -- Primary key
            u.user_id,

            -- User profile
            u.email,
            u.first_name,
            u.last_name,
            u.phone,
            u.zip,

            -- Product flags
            u.is_win_user,
            u.is_serve_user,
            u.eo_activated_at,

            -- Campaign stats (from mart_civics.users)
            u.campaign_count,
            u.non_demo_campaign_count,
            u.verified_campaign_count,
            u.active_campaign_count,
            u.pro_campaign_count,
            u.pledged_campaign_count,
            u.first_campaign_created_at,
            u.last_campaign_created_at,
            u.has_verified_campaign,
            u.has_pledged_campaign,
            -- Demo filter (user-level analog of campaign-grain is_demo filter)
            (u.campaign_count > 0 and u.non_demo_campaign_count = 0) as is_demo_only,

            -- Registration cohort fields
            u.created_at as registered_at,
            date_trunc('month', u.created_at) as registration_month,
            date_trunc('week', u.created_at) as registration_week,
            year(u.created_at) as registration_year,
            quarter(u.created_at) as registration_quarter,

            -- Pro metric
            (u.pro_campaign_count > 0) as is_pro,

            -- Onboarding metric
            m.amplitude_registration_completed_at,
            m.first_dashboard_viewed_at,
            -- Active Candidates metric (7d/30d/90d windows)
            m.last_dashboard_viewed_at,
            m.dashboard_view_count,
            coalesce(
                m.last_dashboard_viewed_at >= current_date - interval 7 days, false
            ) as is_active_candidate_7d,
            coalesce(
                m.last_dashboard_viewed_at >= current_date - interval 30 days, false
            ) as is_active_candidate_30d,
            coalesce(
                m.last_dashboard_viewed_at >= current_date - interval 90 days, false
            ) as is_active_candidate_90d,
            m.registration_country,
            coalesce(
                m.registration_country = 'United States'
                and m.first_dashboard_viewed_at is not null
                and m.amplitude_registration_completed_at is not null
                and m.first_dashboard_viewed_at >= m.amplitude_registration_completed_at
                and m.first_dashboard_viewed_at
                <= m.amplitude_registration_completed_at + interval 14 days,
                false
            ) as is_onboarded,
            m.onboarding_completed_at,
            (m.onboarding_completed_at is not null) as has_completed_onboarding_flow,
            -- Coverage flag for core Amplitude-backed user milestones.
            (
                m.amplitude_registration_completed_at is not null
                or m.first_dashboard_viewed_at is not null
                or m.onboarding_completed_at is not null
                or m.first_campaign_sent_at is not null
                or m.pro_upgrade_completed_at is not null
                or m.first_sms_poll_sent_at is not null
            ) as has_amplitude_data,
            (u.created_at >= '2023-12-10') as is_post_amplitude_registration,

            -- Election date context (for dashboard cohort filtering)
            ce.next_election_date,
            ce.last_election_date,
            coalesce(ce.next_election_date, ce.last_election_date) as election_date,

            -- Activated metric
            m.first_campaign_sent_at,
            (m.first_campaign_sent_at is not null) as is_activated,
            m.first_activation_channel,
            m.first_activation_is_self_reported,
            m.total_campaigns_sent,
            m.total_recipient_count,
            m.total_outreach_contacts,

            -- Product Output: made something that left the product. Broader than
            -- is_activated and a different question, so the two sit together here
            -- rather than one replacing the other.
            pa.product_output_at,
            coalesce(pa.has_product_output, false) as has_product_output,
            -- The free variant ships beside the full one deliberately. Most output
            -- legs are paywalled, so a model that trains on has_product_output
            -- learns who paid; keeping the safe label one column away is what
            -- makes that easy to avoid rather than easy to miss.
            pa.free_product_output_at,
            coalesce(pa.has_free_product_output, false) as has_free_product_output
        from users u
        left join milestones m on u.user_id = m.user_id
        left join campaign_elections ce on u.user_id = ce.user_id
        left join product_activity pa on u.user_id = pa.user_id
    )

select *
from final
