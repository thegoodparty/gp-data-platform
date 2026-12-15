with
    source as (
        select
            * except (
                `created_at`, `onboarding_completed_at`, `pledged_at`, `updated_at`
            ),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(
                `onboarding_completed_at` as timestamp_ntz
            ) as `onboarding_completed_at`,
            cast(`pledged_at` as timestamp_ntz) as `pledged_at`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
        from {{ source("gp_api", "elected_office") }}
    ),
    renamed as (
        select
            id,
            user_id,
            created_at,
            updated_at,
            campaign_id,
            sworn_in_date,
            organization_slug,
            pledged_at,
            onboarding_completed_at,
            onboarding_step,
            win_source,
            self_reported,
            party,
            elected_date,
            term_start_date,
            term_end_date
        from source
    )
-- gp-api hides prepared offices until a result or finished onboarding.
select *
from renamed
where win_source is distinct from 'pending' or onboarding_completed_at is not null
