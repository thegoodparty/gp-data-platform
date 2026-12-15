select
    id,
    `order`,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    campaign_id,
    description,
    position_id,
    top_issue_id
from {{ source("gp_api", "campaign_position") }}
