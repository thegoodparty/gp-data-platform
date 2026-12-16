select
    id,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    campaign_id,
    user_id,
    type,
    quantity
from {{ source("gp_api", "campaign_update_history") }}
