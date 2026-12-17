select
    id,
    created_at::timestamp_ntz as created_at,
    organization_slug,
    person_id,
    occurred_at::timestamp_ntz as occurred_at,
    outreach_id,
    answered_at::timestamp_ntz as answered_at,
    voicemail_left_at::timestamp_ntz as voicemail_left_at,
    source_call_id,
    manual,
    note
from {{ source("gp_api", "contact_interaction_robocall") }}
