select
    id,
    run_id,
    `rank`,
    title,
    summary,
    details,
    tag_id,
    created_at::timestamp_ntz as created_at,
    answer
from {{ source("gp_api", "feedback_theme") }}
