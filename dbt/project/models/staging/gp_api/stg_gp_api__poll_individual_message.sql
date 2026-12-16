select
    id,
    content,
    created_at::timestamp_ntz as created_at,
    elected_office_id,
    is_opt_out,
    person_cell_phone,
    person_id,
    poll_id,
    outreach_id,
    sender,
    sent_at::timestamp_ntz as sent_at,
    updated_at::timestamp_ntz as updated_at
from {{ source("gp_api", "poll_individual_message") }}
