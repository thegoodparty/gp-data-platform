select
    priority_id,
    inputs_key,
    theme_cells,
    area_tracts,
    computed_at::timestamp_ntz as computed_at,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    bubbles,
    bubbles_key,
    bubbles_computed_at::timestamp_ntz as bubbles_computed_at
from {{ source("gp_api", "priority_results_census") }}
