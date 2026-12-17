select
    id,
    conversation_id,
    submitter_user_id,
    feedback,
    comment,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    agent_message_id
from {{ source("gp_api", "chat_message_feedback") }}
