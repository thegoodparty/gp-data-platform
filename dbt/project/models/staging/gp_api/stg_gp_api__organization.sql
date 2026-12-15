with
    source as (
        select
            * except (`created_at`, `test_mode_created_at`, `updated_at`),
            cast(`created_at` as timestamp_ntz) as `created_at`,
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
-- Hide the organizations of prepared offices.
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
