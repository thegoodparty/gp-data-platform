select
    campaign_id,
    discovery_run_id,
    discovery_status,
    collection_started_at::timestamp_ntz as collection_started_at,
    collection_status
from {{ source("gp_api", "race_opponent_retired_outcome") }}
