select
    id,
    name,
    image_url,
    confidence,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    is_completed,
    completed_date::timestamp_ntz as completed_date,
    response_count,
    scheduled_date::timestamp_ntz as scheduled_date,
    message_content,
    elected_office_id,
    targetaudiencesize,
    estimatedcompletiondate::timestamp_ntz as estimatedcompletiondate
from {{ source("gp_api", "poll") }}
