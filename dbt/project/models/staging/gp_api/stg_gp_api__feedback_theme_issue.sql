select theme_id, issue_id from {{ source("gp_api", "feedback_theme_issue") }}
