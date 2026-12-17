select
    id,
    agent_name,
    organization_slug,
    status,
    manifest,
    shape_hash,
    input,
    artifact,
    error,
    started_at::timestamp_ntz as started_at,
    finished_at::timestamp_ntz as finished_at,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    dispatch_generation
from {{ source("gp_api", "agent_run") }}
