select
    id,
    created_at::timestamp_ntz as created_at,
    campaign_id,
    opponent_name,
    source_type,
    source_url,
    content,
    run_id
from {{ source("gp_api", "race_opponent") }}
