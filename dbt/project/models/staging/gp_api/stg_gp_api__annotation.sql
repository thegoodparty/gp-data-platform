select
    id,
    `start`,
    `end`,
    kind,
    note_id,
    json_path,
    created_at::timestamp as created_at,
    updated_at::timestamp as updated_at,
    resource_id,
    resource_type,
    author_user_id,
    annotation_review_id,
    chat_conversation_id,
    annotation_bug_report_id
from {{ source("gp_api", "annotation") }}
