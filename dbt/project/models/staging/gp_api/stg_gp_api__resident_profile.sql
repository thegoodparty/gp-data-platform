select
    id,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    user_id,
    address_line1,
    address_line2,
    city,
    state,
    zip,
    google_place_id
from {{ source("gp_api", "resident_profile") }}
