select
    id,
    created_at::timestamp_ntz as created_at,
    outreach_id,
    organization_slug,
    person_id,
    phone
from {{ source("gp_api", "outreach_text_recipient") }}
