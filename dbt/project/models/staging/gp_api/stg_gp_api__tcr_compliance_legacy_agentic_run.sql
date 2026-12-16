select filing_id, run_id, run_created_at::timestamp_ntz as run_created_at, completed
from {{ source("gp_api", "tcr_compliance_legacy_agentic_run") }}
