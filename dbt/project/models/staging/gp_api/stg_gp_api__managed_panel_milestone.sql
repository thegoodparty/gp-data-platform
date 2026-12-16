select id, created_at::timestamp_ntz as created_at, enrollment_id, milestone, members
from {{ source("gp_api", "managed_panel_milestone") }}
