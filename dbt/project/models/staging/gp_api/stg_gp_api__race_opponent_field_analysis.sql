select
    id,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    campaign_id,
    sections,
    run_id
from {{ source("gp_api", "race_opponent_field_analysis") }}
