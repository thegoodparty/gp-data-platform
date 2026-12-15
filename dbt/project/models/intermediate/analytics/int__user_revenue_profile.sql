-- The revenue slice of the end-to-end user view: what a user has paid us and
-- what state their subscription is in, at gp-api user grain. One row per user
-- whether or not they ever paid.
--
-- Money is read from charges, not invoices. Invoices cover the Pro
-- subscription and nothing else, so an invoice-only total reports a user who
-- bought a domain, a text-outreach package or a sales-led plan as having paid
-- nothing. Charges see all of it: subscription revenue is about a third of
-- what this account has collected from users who reach a row here.
--
-- Table, not view: a six-relation join with two aggregations, read by the wide
-- journey table and by its tests.
{{ config(materialized="table") }}

with
    keys as (
        select user_id, stripe_customer_id, stripe_customer_count
        from {{ ref("int__user_resolved_keys") }}
    ),

    pro_state as (select user_id, pro_campaign_count from {{ ref("users") }}),

    -- Typed per charge in one place, so the period events and these totals agree.
    classified as (select * from {{ ref("int__user_stripe_charges") }}),

    revenue as (
        select
            user_id,
            count(*) as payment_count,
            sum(amount_captured_usd) as lifetime_paid_usd,
            sum(amount_refunded_usd) as lifetime_refunded_usd,
            sum(
                case
                    when revenue_line = 'subscription' then amount_captured_usd else 0
                end
            ) as subscription_paid_usd,
            sum(
                case when revenue_line = 'one_off' then amount_captured_usd else 0 end
            ) as one_off_paid_usd,
            sum(
                case when revenue_line = 'sales_led' then amount_captured_usd else 0 end
            ) as sales_led_paid_usd,
            sum(
                case
                    when revenue_line = 'unclassified' then amount_captured_usd else 0
                end
            ) as unclassified_paid_usd,
            min(created_at) as first_payment_at,
            max(created_at) as last_payment_at,
            -- Kept apart from first_payment_at because a Pro user who bought a
            -- domain first would otherwise be dated to that purchase, and a
            -- domain purchase is not a Pro signal.
            min(
                case when revenue_line = 'subscription' then created_at end
            ) as first_subscription_payment_at
        from classified
        group by user_id
    ),

    -- One customer can hold several subscriptions. Current state is the live
    -- one where there is one, and otherwise the most recent, so a churned user
    -- keeps the subscription they churned out of rather than going null.
    ranked_subscriptions as (
        select
            stripe_customer_id,
            subscription_status,
            started_at,
            canceled_at,
            ended_at,
            will_cancel_at_period_end,
            current_period_end_at,
            plan_amount_usd,
            count(*) over (partition by stripe_customer_id) as subscription_count,
            row_number() over (
                partition by stripe_customer_id
                order by
                    case
                        when subscription_status in ('active', 'trialing', 'past_due')
                        then 0
                        else 1
                    end,
                    created_at desc
            ) as rn
        from {{ ref("stg_airbyte_source_finance__stripe_api_subscriptions") }}
        where stripe_customer_id is not null and is_livemode
    ),

    current_subscription as (select * from ranked_subscriptions where rn = 1),

    -- One Stripe customer can sit on two user rows, 41 do today. Both rows
    -- carry the customer's real total, because both accounts belong to the
    -- payer who made the charge. What that breaks is a sum over the table,
    -- which counts the money twice; this flag makes the dedupe a single
    -- filter, so summing where it is true gives the collected figure.
    stripe_customer_owner as (
        select
            user_id,
            row_number() over (partition by stripe_customer_id order by user_id)
            = 1 as is_primary_stripe_customer_row
        from keys
        where stripe_customer_id is not null
    ),

    -- Every observed state, not deduplicated versions, so the first archived
    -- Pro sighting survives. A user already Pro when the archive opened
    -- (2026-04-13) has no observable transition. Live rows carry updated_at,
    -- not an observation time, so only archived rows date the first sighting.
    pro_versions as (
        select
            user_id,
            min(case when is_archived then observed_at end) as first_seen_at,
            min(case when is_pro then observed_at end) as first_pro_seen_at
        from
            (
                select user_id, is_pro, observed_at, true as is_archived
                from {{ ref("stg_archives__raw_gp_api_db_campaign") }}
                union all
                select user_id, is_pro, cast(updated_at as timestamp), false
                from {{ ref("stg_gp_api__campaign") }}
            )
        group by user_id
    ),

    pro_transition as (
        select user_id, first_pro_seen_at
        from pro_versions
        where first_pro_seen_at > first_seen_at
    )

select
    k.user_id,
    coalesce(p.pro_campaign_count, 0) > 0 as is_pro,
    coalesce(p.pro_campaign_count, 0) as pro_campaign_count,

    -- Stripe dates half the Pro population and the archive adds a sliver; the
    -- rest were flagged Pro by a route that left no timestamp anywhere. The
    -- source column is published beside the date because the two routes do not
    -- mean the same thing: one is when they paid, the other is when we first
    -- saw the flag on.
    case
        when coalesce(p.pro_campaign_count, 0) = 0
        then null
        when r.first_subscription_payment_at is not null
        then r.first_subscription_payment_at
        else pt.first_pro_seen_at
    end as pro_since,
    case
        when coalesce(p.pro_campaign_count, 0) = 0
        then null
        when r.first_subscription_payment_at is not null
        then 'stripe_first_subscription_payment'
        when pt.first_pro_seen_at is not null
        then 'campaign_version_change'
        else 'undated'
    end as pro_since_source,

    k.stripe_customer_id is not null as has_stripe_customer,
    -- How many user rows share this customer id, 41 of which sit on two.
    k.stripe_customer_count as shared_stripe_customer_user_count,
    -- True for users whose customer id is theirs alone and for one of each
    -- shared pair. Sum the money columns with this as a filter; without it a
    -- table-level total overstates collections by about 1%.
    coalesce(o.is_primary_stripe_customer_row, true) as is_primary_stripe_customer_row,

    -- Zero where we can see Stripe and nothing was paid, zero as well where
    -- there is no customer at all: a user with no Stripe customer has paid us
    -- nothing, which is a fact and not an absence.
    coalesce(r.payment_count, 0) as payment_count,
    coalesce(r.lifetime_paid_usd, 0) as lifetime_paid_usd,
    coalesce(r.lifetime_refunded_usd, 0) as lifetime_refunded_usd,
    coalesce(r.lifetime_paid_usd, 0)
    - coalesce(r.lifetime_refunded_usd, 0) as lifetime_net_usd,
    coalesce(r.subscription_paid_usd, 0) as subscription_paid_usd,
    coalesce(r.one_off_paid_usd, 0) as one_off_paid_usd,
    coalesce(r.sales_led_paid_usd, 0) as sales_led_paid_usd,
    coalesce(r.unclassified_paid_usd, 0) as unclassified_paid_usd,
    r.first_payment_at,
    r.last_payment_at,
    r.first_subscription_payment_at,

    s.subscription_status,
    coalesce(s.subscription_count, 0) as subscription_count,
    coalesce(
        s.subscription_status in ('active', 'trialing', 'past_due'), false
    ) as has_active_subscription,
    s.started_at as subscription_started_at,
    s.canceled_at as subscription_canceled_at,
    s.ended_at as subscription_ended_at,
    s.current_period_end_at as subscription_period_end_at,
    s.will_cancel_at_period_end as subscription_will_cancel_at_period_end,
    s.plan_amount_usd as subscription_plan_amount_usd
from keys as k
left join pro_state as p using (user_id)
left join revenue as r using (user_id)
left join pro_transition as pt using (user_id)
left join stripe_customer_owner as o using (user_id)
left join current_subscription as s on s.stripe_customer_id = k.stripe_customer_id
