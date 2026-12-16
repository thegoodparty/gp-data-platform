select
    id,
    campaign_id,
    data,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at
from {{ source("gp_api", "campaign_plan_version") }}
