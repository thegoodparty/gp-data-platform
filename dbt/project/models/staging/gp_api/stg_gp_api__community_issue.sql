select
    id,
    organization_slug,
    `list`,
    `rank`,
    category,
    priority,
    title,
    summary,
    detail,
    last_refreshed_run_id,
    created_at::timestamp as created_at,
    updated_at::timestamp as updated_at,
    archived_at::timestamp as archived_at
from {{ source("gp_api", "community_issue") }}
