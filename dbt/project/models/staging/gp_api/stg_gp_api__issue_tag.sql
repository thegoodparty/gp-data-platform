select
    id,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    organization_slug,
    name,
    normalized_name,
    status,
    source,
    declared_top_issue_id,
    proposed_by_run_id,
    merged_into_id
from {{ source("gp_api", "issue_tag") }}
