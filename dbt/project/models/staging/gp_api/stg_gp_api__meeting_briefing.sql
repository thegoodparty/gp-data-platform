select
    id,
    artifact,
    artifact_key,
    artifact_bucket,
    meeting_time,
    meeting_timezone,
    elected_office_id,
    experiment_run_id,
    agent_run_id,
    meeting_date,
    created_at::timestamp as created_at,
    updated_at::timestamp as updated_at
from {{ source("gp_api", "meeting_briefing") }}
