select
    priority_id,
    inputs_key,
    `read`,
    computed_at::timestamp_ntz as computed_at,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at
from {{ source("gp_api", "priority_read") }}
