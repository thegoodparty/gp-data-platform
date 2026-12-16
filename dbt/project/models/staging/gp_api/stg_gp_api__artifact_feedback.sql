select
    id,
    comment,
    feedback,
    artifact_id,
    briefing_id,
    artifact_type,
    organization_slug,
    submitter_user_id,
    created_at::timestamp as created_at,
    updated_at::timestamp as updated_at
from {{ source("gp_api", "artifact_feedback") }}
