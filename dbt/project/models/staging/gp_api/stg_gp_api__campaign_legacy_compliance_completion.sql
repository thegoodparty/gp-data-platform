select campaign_id, run_id, run_created_at::timestamp_ntz as run_created_at
from {{ source("gp_api", "campaign_legacy_compliance_completion") }}
