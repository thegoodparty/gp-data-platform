select outreach_id, attempted_at::timestamp_ntz as attempted_at
from {{ source("gp_api", "outreach_opt_out_reconcile") }}
