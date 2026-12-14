with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (`created_at`, `owner_id`, `test_mode_created_at`, `updated_at`),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`owner_id` as bigint) as `owner_id`,
            cast(`test_mode_created_at` as timestamp_ntz) as `test_mode_created_at`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
        from {{ source("gp_api", "organization") }}
    ),
    renamed as (
        select
            slug,
            owner_id,
            position_id,
            custom_position_name,
            override_district_id,
            created_at,
            updated_at
        from source
    )
-- gp-api creates an organization for each prepared office (see the
-- elected_office model) and shows neither until the office becomes real.
select *
from renamed
where
    slug not in (
        select organization_slug
        from {{ source("gp_api", "elected_office") }}
        where
            win_source = 'pending'
            and onboarding_completed_at is null
            and organization_slug is not null
    )
