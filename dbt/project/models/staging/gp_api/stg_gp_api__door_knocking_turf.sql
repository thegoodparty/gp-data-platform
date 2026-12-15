select
    id,
    name,
    color,
    purpose,
    geo_poly,
    created_at::timestamp_ntz as created_at,
    deleted_at::timestamp_ntz as deleted_at,
    updated_at::timestamp_ntz as updated_at,
    voter_file_filter_id
from {{ source("gp_api", "door_knocking_turf") }}
