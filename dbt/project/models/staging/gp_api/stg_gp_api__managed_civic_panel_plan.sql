select
    id,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    organization_slug,
    invite_message,
    consent_version,
    first_send_date,
    created_by_user_id
from {{ source("gp_api", "managed_civic_panel_plan") }}
