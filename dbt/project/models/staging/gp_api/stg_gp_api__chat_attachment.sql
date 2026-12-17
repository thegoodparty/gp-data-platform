select
    id,
    conversation_id,
    owner_user_id,
    source,
    source_url,
    storage_key,
    file_name,
    mime_type,
    size_bytes,
    page_count,
    status,
    extracted_text,
    failure_reason,
    ready_at::timestamp_ntz as ready_at,
    created_at::timestamp_ntz as created_at
from {{ source("gp_api", "chat_attachment") }}
