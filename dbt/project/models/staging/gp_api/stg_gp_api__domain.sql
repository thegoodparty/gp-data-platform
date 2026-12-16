select
    id,
    name,
    price::decimal(12, 2) as price,
    status,
    created_at::timestamp_ntz as created_at,
    payment_id,
    updated_at::timestamp_ntz as updated_at,
    website_id,
    operation_id,
    email_forwarding_domain_id
from {{ source("gp_api", "domain") }}
