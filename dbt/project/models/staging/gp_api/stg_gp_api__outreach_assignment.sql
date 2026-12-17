select
    id,
    created_at::timestamp_ntz as created_at,
    organization_slug,
    outreach_id,
    assignee_user_id,
    assigned_by_user_id
from {{ source("gp_api", "outreach_assignment") }}
