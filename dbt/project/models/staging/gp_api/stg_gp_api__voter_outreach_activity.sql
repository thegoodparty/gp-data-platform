select
    id,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    campaign_id,
    lal_voter_id,
    outreach_type,
    attribution_source,
    occurred_at::timestamp_ntz as occurred_at,
    outreach_id,
    metadata,
    source_id
from {{ source("gp_api", "voter_outreach_activity") }}
