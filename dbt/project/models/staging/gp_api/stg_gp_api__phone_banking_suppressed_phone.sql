select id, created_at::timestamp_ntz as created_at, organization_slug, phone
from {{ source("gp_api", "phone_banking_suppressed_phone") }}
