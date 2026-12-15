select
    id,
    body,
    issue,
    `order`,
    title,
    run_id,
    campaign_id,
    sms_message,
    opponent_name,
    created_at::timestamp as created_at,
    updated_at::timestamp as updated_at
from {{ source("gp_api", "race_opponent_standout_action") }}
