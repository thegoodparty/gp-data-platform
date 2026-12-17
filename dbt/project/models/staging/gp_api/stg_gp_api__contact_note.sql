select
    id,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    organization_slug,
    person_id,
    body,
    actor_user_id
from {{ source("gp_api", "contact_note") }}
