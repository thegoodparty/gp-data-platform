select
    id,
    outreach_id,
    send_seq,
    text_count,
    status,
    stripe_checkout_session_id,
    approved_at::timestamp_ntz as approved_at,
    approved_by,
    created_at::timestamp_ntz as created_at,
    denied_at::timestamp_ntz as denied_at,
    denied_by,
    denied_reason
from {{ source("gp_api", "outreach_poll_expansion") }}
