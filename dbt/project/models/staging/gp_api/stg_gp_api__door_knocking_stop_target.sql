select
    id,
    name,
    person_id,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    address_key,
    door_knocking_stop_id
from {{ source("gp_api", "door_knocking_stop_target") }}
