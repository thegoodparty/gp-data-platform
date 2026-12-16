select
    id,
    zip,
    name,
    email,
    phone,
    avatar,
    last_name,
    meta_data,
    meta_data:hubspotid::string as hubspot_contact_id,
    meta_data:customerid::string as stripe_customer_id,
    created_at::timestamp_ntz as created_at,
    first_name,
    updated_at::timestamp_ntz as updated_at,
    has_password
from {{ source("gp_api", "user") }}
where {{ dsar_first_party_not_suppressed("id", "gp_api_user_id", "email", "phone") }}
