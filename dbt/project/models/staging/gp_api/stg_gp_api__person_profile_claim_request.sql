select
    id,
    person_id,
    requester_name,
    requester_email,
    created_at::timestamp_ntz as created_at,
    marketing_consent,
    source
from {{ source("gp_api", "person_profile_claim_request") }}
