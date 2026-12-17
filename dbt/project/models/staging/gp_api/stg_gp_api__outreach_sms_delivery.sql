select outreach_id, delivered, failed, unconfirmed, read_at::timestamp_ntz as read_at
from {{ source("gp_api", "outreach_sms_delivery") }}
