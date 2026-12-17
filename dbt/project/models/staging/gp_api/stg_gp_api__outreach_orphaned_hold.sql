select
    id,
    created_at::timestamp_ntz as created_at,
    payment_intent_id,
    outreach_id,
    reason,
    voided_at::timestamp_ntz as voided_at
from {{ source("gp_api", "outreach_orphaned_hold") }}
