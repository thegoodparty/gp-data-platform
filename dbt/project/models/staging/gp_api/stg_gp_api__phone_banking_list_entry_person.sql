select
    id,
    name,
    person_id,
    created_at::timestamp_ntz as created_at,
    first_name,
    updated_at::timestamp_ntz as updated_at,
    phone_banking_list_entry_id
from {{ source("gp_api", "phone_banking_list_entry_person") }}
