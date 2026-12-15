select
    id,
    lat,
    lng,
    seq,
    created_at::timestamp_ntz as created_at,
    leg_meters,
    updated_at::timestamp_ntz as updated_at,
    leg_seconds,
    display_address,
    door_knocking_turf_id
from {{ source("gp_api", "door_knocking_stop") }}
