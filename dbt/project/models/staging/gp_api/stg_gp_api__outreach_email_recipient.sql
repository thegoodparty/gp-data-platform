select
    id,
    outreach_email_id,
    sender_id,
    email,
    first_name,
    last_name,
    status,
    claimed_at::timestamp_ntz as claimed_at,
    ses_message_id,
    sent_at::timestamp_ntz as sent_at,
    bounced_at::timestamp_ntz as bounced_at,
    complained_at::timestamp_ntz as complained_at,
    delivered_at::timestamp_ntz as delivered_at,
    first_clicked_at::timestamp_ntz as first_clicked_at,
    first_opened_at::timestamp_ntz as first_opened_at,
    bounce_type,
    retry_count
from {{ source("gp_api", "outreach_email_recipient") }}
