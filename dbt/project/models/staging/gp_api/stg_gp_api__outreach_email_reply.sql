select
    id,
    created_at::timestamp_ntz as created_at,
    sender_id,
    outreach_email_id,
    from_email,
    subject,
    raw_object_key,
    classification,
    forwarded_at::timestamp_ntz as forwarded_at
from {{ source("gp_api", "outreach_email_reply") }}
