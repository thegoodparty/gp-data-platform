select
    id,
    elected_office_id,
    type,
    title,
    summary,
    cta_label,
    cta_href,
    due_date::timestamp_ntz as due_date,
    source_external_id,
    source_item_id,
    dismissed_at::timestamp_ntz as dismissed_at,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    completed_at::timestamp_ntz as completed_at,
    snoozed_until::timestamp_ntz as snoozed_until
from {{ source("gp_api", "dashboard_card") }}
