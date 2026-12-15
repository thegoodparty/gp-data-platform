select
    id,
    experiment_key,
    state,
    county,
    precinct,
    arm,
    p_treatment,
    assigned_for_district_id,
    assigned_for_campaign_id,
    landlines_at_assignment,
    created_at::timestamp_ntz as created_at
from {{ source("gp_api", "robocall_experiment_precinct") }}
