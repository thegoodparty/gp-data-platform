select
    id,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    audio_key,
    passed,
    checked_at::timestamp_ntz as checked_at,
    audio_etag
from {{ source("gp_api", "robocall_compliance_result") }}
