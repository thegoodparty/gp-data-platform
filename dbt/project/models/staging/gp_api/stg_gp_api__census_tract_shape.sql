select tract_geoid, shape, created_at::timestamp_ntz as created_at
from {{ source("gp_api", "census_tract_shape") }}
