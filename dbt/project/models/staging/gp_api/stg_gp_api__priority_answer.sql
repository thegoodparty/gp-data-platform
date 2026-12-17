select
    id,
    organization_slug,
    outreach_id,
    person_id,
    source,
    source_id,
    code,
    model,
    coded_at::timestamp_ntz as coded_at,
    created_at::timestamp_ntz as created_at
from {{ source("gp_api", "priority_answer") }}
