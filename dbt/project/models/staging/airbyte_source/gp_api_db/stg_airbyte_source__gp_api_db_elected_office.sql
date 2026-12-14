with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (
                `campaign_id`,
                `created_at`,
                `onboarding_completed_at`,
                `pledged_at`,
                `updated_at`,
                `user_id`
            ),
            cast(`campaign_id` as bigint) as `campaign_id`,
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(
                `onboarding_completed_at` as timestamp_ntz
            ) as `onboarding_completed_at`,
            cast(`pledged_at` as timestamp_ntz) as `pledged_at`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`,
            cast(`user_id` as bigint) as `user_id`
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
-- A prepared office (win_source `pending`, onboarding not finished) is gp-api's
-- placeholder for an ever-Pro campaign whose result is not in. It holds no
-- office, and gp-api shows it on no read, so it stays out of the models too.
select *
from renamed
where win_source is distinct from 'pending' or onboarding_completed_at is not null
