select
    id,
    campaign_id,
    background,
    rewrite_count,
    created_at::timestamp as created_at,
    updated_at::timestamp as updated_at
from {{ source("gp_api", "campaign_story") }}
