select
    id,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    campaign_id,
    bucket,
    evidence,
    input_hash,
    model,
    computed_at::timestamp_ntz as computed_at
from {{ source("gp_api", "campaign_ideology") }}
