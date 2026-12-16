select
    run_id,
    experiment_type,
    stage,
    status,
    priority,
    data_quality,
    error,
    params,
    cost_usd,
    duration_seconds,
    resume_attempts,
    artifact_bucket,
    artifact_key,
    organization_slug,
    created_at::timestamp as created_at,
    updated_at::timestamp as updated_at,
    resume_scheduled_for::timestamp as resume_scheduled_for
from {{ source("gp_api", "experiment_run") }}
