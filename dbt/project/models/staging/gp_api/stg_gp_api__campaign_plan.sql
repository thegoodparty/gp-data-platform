select
    id,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    campaign_info_hash,
    plan,
    raw_json,
    campaign_id
from {{ source("gp_api", "campaign_plan") }}
