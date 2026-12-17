select
    id,
    elected_office_id,
    artifact,
    source_run_id,
    source_run_created_at::timestamp_ntz as source_run_created_at,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at
from {{ source("gp_api", "meeting_schedule") }}
