select
    id,
    mtfcc,
    mtfcc_type,
    geo_id,
    name,
    state,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at
from {{ source("gp_api", "census_entity") }}
