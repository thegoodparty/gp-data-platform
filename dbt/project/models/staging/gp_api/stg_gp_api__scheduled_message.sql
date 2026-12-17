select
    id,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    scheduled_at::timestamp_ntz as scheduled_at,
    campaign_id,
    sent_at::timestamp_ntz as sent_at,
    message_config,
    processing,
    error
from {{ source("gp_api", "scheduled_message") }}
