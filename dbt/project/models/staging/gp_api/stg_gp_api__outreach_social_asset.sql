select
    id,
    outreach_social_id,
    created_at::timestamp_ntz as created_at,
    platform,
    kind,
    text,
    caption
from {{ source("gp_api", "outreach_social_asset") }}
