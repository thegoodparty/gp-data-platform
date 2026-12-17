select
    tract_geoid,
    name,
    source,
    street,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    lat,
    lng
from {{ source("gp_api", "census_tract_name") }}
