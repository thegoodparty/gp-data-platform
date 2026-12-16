select
    id,
    name,
    script,
    purpose,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    sheet_count,
    organization_slug,
    voter_file_filter_id
from {{ source("gp_api", "phone_banking_list") }}
