select
    user_id,
    reply_id,
    favorited_at::timestamp_ntz as favorited_at,
    read_at::timestamp_ntz as read_at
from {{ source("gp_api", "outreach_reply_flag") }}
