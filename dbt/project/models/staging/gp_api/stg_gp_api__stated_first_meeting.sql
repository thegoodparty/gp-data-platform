select
    id,
    elected_office_id,
    meeting_date,
    meeting_time,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at
from {{ source("gp_api", "stated_first_meeting") }}
