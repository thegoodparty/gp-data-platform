select `key`, event_count, processed_at::timestamp_ntz as processed_at
from {{ source("gp_api", "outreach_email_event_file") }}
