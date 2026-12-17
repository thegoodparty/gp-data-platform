select
    outreach_id,
    topic,
    tone,
    audience_kind,
    bias_overridden,
    last_analysis_at::timestamp_ntz as last_analysis_at,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at
from {{ source("gp_api", "outreach_poll") }}
