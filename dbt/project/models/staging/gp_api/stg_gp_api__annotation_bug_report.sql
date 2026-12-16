select id, description, submitted_at::timestamp as submitted_at
from {{ source("gp_api", "annotation_bug_report") }}
