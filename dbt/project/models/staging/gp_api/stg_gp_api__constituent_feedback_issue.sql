select
    id,
    created_at::timestamp_ntz as created_at,
    feedback_id,
    `position`,
    issue_label,
    stance,
    desired_outcome,
    proposed_issue_label,
    proposed_stance,
    proposed_desired_outcome
from {{ source("gp_api", "constituent_feedback_issue") }}
