select
    organization_slug,
    inputs_key,
    bubbles,
    computed_at::timestamp_ntz as computed_at,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at
from {{ source("gp_api", "civic_panel_bubbles") }}
