-- One row per campaign version: a distinct campaign id, election date,
-- position, office and state. gp-api overwrites a campaign in place, so earlier
-- versions come from the frozen archive and the current one from the mirror.
with
    archived as (
        select
            observed_at,
            id,
            data,
            slug,
            tier,
            is_pro,
            details,
            did_win,
            is_demo,
            user_id,
            is_active,
            created_at,
            updated_at,
            is_verified,
            date_verified,
            vendor_ts_data,
            completed_task_ids,
            organization_slug,
            false as is_live_version
        from {{ ref("stg_archives__raw_gp_api_db_campaign") }}
    ),

    live as (
        select
            cast(updated_at as timestamp) as observed_at,
            id,
            data,
            slug,
            tier,
            is_pro,
            details,
            did_win,
            is_demo,
            user_id,
            is_active,
            cast(created_at as timestamp) as created_at,
            cast(updated_at as timestamp) as updated_at,
            is_verified,
            cast(date_verified as timestamp) as date_verified,
            vendor_ts_data,
            completed_task_ids,
            organization_slug,
            true as is_live_version
        from {{ ref("stg_gp_api__campaign") }}
    ),

    versioned as (
        select
            *,
            {{
                dbt_utils.generate_surrogate_key(
                    [
                        "id",
                        "details:electiondate::string",
                        "details:positionid::string",
                        "details:office::string",
                        "details:state::string",
                    ]
                )
            }} as campaign_version_id
        from
            (
                select *
                from archived
                union all
                select *
                from live
            )
    )

select
    campaign_version_id,
    observed_at,
    id,
    data,
    slug,
    tier,
    is_pro,
    details,
    did_win,
    is_demo,
    user_id,
    is_active,
    created_at,
    updated_at,
    is_verified,
    date_verified,
    vendor_ts_data,
    completed_task_ids,
    organization_slug,
    is_live_version
from versioned
qualify
    row_number() over (
        partition by campaign_version_id order by is_live_version desc, observed_at desc
    )
    = 1
