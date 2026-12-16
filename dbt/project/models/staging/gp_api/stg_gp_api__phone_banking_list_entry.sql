select
    id,
    seq,
    phone,
    created_at::timestamp_ntz as created_at,
    sheet_index,
    phone_banking_list_id
from {{ source("gp_api", "phone_banking_list_entry") }}
