select
    id,
    created_at::timestamp_ntz as created_at,
    outreach_id,
    `trigger`,
    verdict,
    findings,
    message_hash,
    shadow,
    auto_approved,
    model,
    input_tokens,
    output_tokens,
    duration_ms,
    expired_at::timestamp_ntz as expired_at
from {{ source("gp_api", "outreach_review") }}
