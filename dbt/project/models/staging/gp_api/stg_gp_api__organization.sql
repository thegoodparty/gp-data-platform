-- Hide the organizations of prepared offices.
select
    slug,
    owner_id,
    position_id,
    custom_position_name,
    override_district_id,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at
from {{ source("gp_api", "organization") }}
where
    slug not in (
        select organization_slug
        from {{ source("gp_api", "elected_office") }}
        where
            win_source = 'pending'
            and onboarding_completed_at is null
            and organization_slug is not null
    )
