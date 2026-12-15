select
    id,
    name,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    top_issue_id
from {{ source("gp_api", "position") }}
