select
    id,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    organization_slug,
    status,
    invite_message,
    consent_version,
    approved_at::timestamp_ntz as approved_at,
    approved_by_user_id,
    goal_members,
    free_text_cap,
    free_texts_used,
    ready_at::timestamp_ntz as ready_at,
    paused_at::timestamp_ntz as paused_at,
    stopped_at::timestamp_ntz as stopped_at,
    confirmation_due_at::timestamp_ntz as confirmation_due_at,
    first_send_date
from {{ source("gp_api", "managed_civic_panel") }}
