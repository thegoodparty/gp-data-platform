select
    id,
    data,
    slug,
    tier,
    is_pro,
    details,
    did_win,
    is_demo,
    user_id,
    is_active,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    is_verified,
    date_verified::timestamp_ntz as date_verified,
    vendor_ts_data,
    completed_task_ids,
    organization_slug
from {{ source("gp_api", "campaign") }}
where {{ dsar_not_suppressed("user_id", "gp_api_user_id") }}
