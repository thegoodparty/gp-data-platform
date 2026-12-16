select
    id,
    outreach_id,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    purpose,
    draft_message
from {{ source("gp_api", "outreach_social") }}
