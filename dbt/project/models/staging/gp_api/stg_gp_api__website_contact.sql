select
    id,
    name,
    email,
    phone,
    message,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    website_id,
    sms_consent
from {{ source("gp_api", "website_contact") }}
