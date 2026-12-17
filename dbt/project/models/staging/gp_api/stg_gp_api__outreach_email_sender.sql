select
    id,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    organization_slug,
    local_part,
    display_name,
    forward_to_email,
    pending_forward_to_email,
    pending_forward_expires_at::timestamp_ntz as pending_forward_expires_at,
    warming_step,
    ses_tenant_name,
    warming_advanced_at::timestamp_ntz as warming_advanced_at
from {{ source("gp_api", "outreach_email_sender") }}
