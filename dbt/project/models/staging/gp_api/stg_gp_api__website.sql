select
    id,
    status,
    content,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    campaign_id,
    vanity_path
from {{ source("gp_api", "website") }}
