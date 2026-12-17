select
    id,
    elected_office_id,
    priority_id,
    priority_activated,
    picked_at::timestamp_ntz as picked_at,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at
from {{ source("gp_api", "priority_focus_choice") }}
