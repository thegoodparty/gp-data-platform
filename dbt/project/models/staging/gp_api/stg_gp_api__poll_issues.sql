select
    id,
    title,
    details,
    poll_id,
    summary,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    response_count,
    representativecomments
from {{ source("gp_api", "poll_issues") }}
