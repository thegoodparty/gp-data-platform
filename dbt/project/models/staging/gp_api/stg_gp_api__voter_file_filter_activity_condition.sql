select
    id,
    created_at::timestamp_ntz as created_at,
    voter_file_filter_id,
    outreach_type,
    outreach_id,
    actions
from {{ source("gp_api", "voter_file_filter_activity_condition") }}
