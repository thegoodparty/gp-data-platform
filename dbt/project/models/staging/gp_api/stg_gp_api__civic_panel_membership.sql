select
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    civic_panel_id,
    user_id,
    consent_version,
    consent_accepted_at::timestamp_ntz as consent_accepted_at
from {{ source("gp_api", "civic_panel_membership") }}
