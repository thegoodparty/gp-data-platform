select theme_id, feedback_id, id, text_reply_id
from {{ source("gp_api", "feedback_theme_member") }}
