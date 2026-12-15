select
    id,
    kind,
    run_id,
    status,
    attempts,
    campaign_id,
    opponent_name,
    election_candidacy_id,
    created_at::timestamp as created_at,
    updated_at::timestamp as updated_at,
    completed_at::timestamp as completed_at,
    last_viewed_at::timestamp as last_viewed_at
from {{ source("gp_api", "race_opponent_research") }}
