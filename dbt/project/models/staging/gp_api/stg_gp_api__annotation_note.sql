select
    id, body, created_at::timestamp as created_at, updated_at::timestamp as updated_at
from {{ source("gp_api", "annotation_note") }}
