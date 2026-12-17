select
    id,
    meeting_briefing_id,
    briefing_item_id,
    priority_id,
    community_issue_id,
    created_at::timestamp_ntz as created_at
from {{ source("gp_api", "meeting_briefing_item_link") }}
