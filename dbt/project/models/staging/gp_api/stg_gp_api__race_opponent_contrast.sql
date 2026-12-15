select
    id,
    status,
    routing,
    issue_tag,
    edit_count,
    finding_id,
    source_url,
    campaign_id,
    opponent_fact,
    candidate_fact,
    routed_story_id,
    contrast_sentence,
    routed_website_id,
    routed_outreach_id,
    created_at::timestamp as created_at,
    updated_at::timestamp as updated_at
from {{ source("gp_api", "race_opponent_contrast") }}
