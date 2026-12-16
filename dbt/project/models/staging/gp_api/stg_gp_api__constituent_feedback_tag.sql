select feedback_id, tag_id, run_id, created_at::timestamp_ntz as created_at
from {{ source("gp_api", "constituent_feedback_tag") }}
