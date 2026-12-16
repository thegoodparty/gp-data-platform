select
    id,
    elected_office_id,
    type,
    description,
    experiment_run_id,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    agent_run_id
from {{ source("gp_api", "meeting_resource_location") }}
