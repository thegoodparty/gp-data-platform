select
    id,
    run_id,
    sections,
    campaign_id,
    opponent_name,
    created_at::timestamp as created_at,
    updated_at::timestamp as updated_at
from {{ source("gp_api", "race_opponent_summary") }}
