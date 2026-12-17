select
    id,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    organization_slug,
    user_id,
    role,
    invited_by_user_id
from {{ source("gp_api", "organization_membership") }}
