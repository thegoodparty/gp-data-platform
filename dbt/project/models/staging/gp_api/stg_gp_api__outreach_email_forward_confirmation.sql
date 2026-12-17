select id, created_at::timestamp_ntz as created_at, sender_id
from {{ source("gp_api", "outreach_email_forward_confirmation") }}
