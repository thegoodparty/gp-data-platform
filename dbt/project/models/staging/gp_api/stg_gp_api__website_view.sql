select id, created_at::timestamp_ntz as created_at, visitor_id, website_id
from {{ source("gp_api", "website_view") }}
