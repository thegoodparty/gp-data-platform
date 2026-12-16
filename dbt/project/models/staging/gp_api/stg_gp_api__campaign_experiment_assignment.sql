select
    id,
    campaign_id,
    flag_key,
    arm,
    owner_user_id,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at
from {{ source("gp_api", "campaign_experiment_assignment") }}
