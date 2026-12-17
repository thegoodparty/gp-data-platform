select
    id,
    person_id,
    note,
    requested_at::timestamp_ntz as requested_at,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    applied_by,
    cleared_at::timestamp_ntz as cleared_at,
    cleared_by
from {{ source("gp_api", "person_profile_removal") }}
