select
    id,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    enrollment_id,
    wave,
    voter_file_filter_id,
    steered_toward,
    sent_at::timestamp_ntz as sent_at,
    reply_window_ends_at::timestamp_ntz as reply_window_ends_at,
    closed_at::timestamp_ntz as closed_at,
    joined_members,
    replies_uploaded_at::timestamp_ntz as replies_uploaded_at,
    stall_alerted_at::timestamp_ntz as stall_alerted_at
from {{ source("gp_api", "managed_panel_wave") }}
