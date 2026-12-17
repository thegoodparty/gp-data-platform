select
    id,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    email,
    organization_slug,
    reason,
    message_type,
    revoked_at::timestamp_ntz as revoked_at
from {{ source("gp_api", "outreach_email_suppression") }}
