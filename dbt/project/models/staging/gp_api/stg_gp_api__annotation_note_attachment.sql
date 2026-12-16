select
    id,
    note_id,
    ocr_text,
    file_name,
    mime_type,
    ocr_error,
    ocr_status,
    storage_key,
    size_bytes,
    created_at::timestamp as created_at,
    ocr_completed_at::timestamp as ocr_completed_at
from {{ source("gp_api", "annotation_note_attachment") }}
