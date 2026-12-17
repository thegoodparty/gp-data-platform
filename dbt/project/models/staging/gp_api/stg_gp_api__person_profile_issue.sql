select
    id,
    person_profile_id,
    issue_id,
    visible,
    transparency,
    sort_order,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    status
from {{ source("gp_api", "person_profile_issue") }}
