select
    id,
    note,
    manual,
    person_id,
    created_at::timestamp_ntz as created_at,
    occurred_at::timestamp_ntz as occurred_at,
    outreach_id,
    opted_out_at::timestamp_ntz as opted_out_at,
    responded_at::timestamp_ntz as responded_at,
    source_event_id,
    organization_slug
from {{ source("gp_api", "contact_interaction_text") }}
