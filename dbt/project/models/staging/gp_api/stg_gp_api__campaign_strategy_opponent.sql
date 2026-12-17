select
    id,
    created_at::timestamp_ntz as created_at,
    campaign_strategy_id,
    full_name,
    party_affiliation,
    incumbent,
    ballotpedia_url,
    website_url,
    generated,
    source_run_id
from {{ source("gp_api", "campaign_strategy_opponent") }}
