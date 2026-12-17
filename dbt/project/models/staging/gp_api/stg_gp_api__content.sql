select
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    id,
    type,
    data
from {{ source("gp_api", "content") }}
