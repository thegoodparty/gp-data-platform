select
    id,
    created_at::timestamp_ntz as created_at,
    campaign_pk_str,
    outreach_id,
    reason,
    aborted_at::timestamp_ntz as aborted_at
from {{ source("gp_api", "robocall_orphaned_campaign") }}
