select
    id,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    door_knocking_turf_id,
    mode,
    `loop`,
    total_seconds,
    total_meters,
    credits,
    path_geometry
from {{ source("gp_api", "door_knocking_route") }}
