select
    id,
    updated_at::timestamp_ntz as updated_at,
    organization_slug,
    person_id,
    field,
    value
from {{ source("gp_api", "contact_current_status") }}
