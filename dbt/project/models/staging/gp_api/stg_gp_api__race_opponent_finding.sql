select
    id,
    created_at::timestamp_ntz as created_at,
    research_id,
    claim,
    source_url,
    source_extract,
    source_title,
    source_reachable_at::timestamp_ntz as source_reachable_at,
    category,
    occurred_at::timestamp_ntz as occurred_at,
    drafted_response
from {{ source("gp_api", "race_opponent_finding") }}
