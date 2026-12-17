select
    id,
    created_at::timestamp_ntz as created_at,
    organization_slug,
    campaign_id,
    peerly_list_id,
    voter_file_filter_id,
    excluded_opted_out_count,
    excluded_duplicate_phone_count,
    build_error,
    build_status,
    build_attempts,
    last_seen_leads_loaded,
    request_snapshot,
    updated_at::timestamp_ntz as updated_at,
    leads_loaded,
    send_cap_texts
from {{ source("gp_api", "peerly_phone_list") }}
