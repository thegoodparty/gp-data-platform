select
    id,
    `field`,
    `source`,
    to_value,
    person_id,
    source_id,
    created_at::timestamp_ntz as created_at,
    from_value,
    actor_user_id,
    organization_slug
from {{ source("gp_api", "contact_status_event") }}
