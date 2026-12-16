select
    id,
    body,
    reviewer_email,
    reviewer_clerk_sub,
    created_at::timestamp as created_at,
    updated_at::timestamp as updated_at
from {{ source("gp_api", "annotation_review") }}
