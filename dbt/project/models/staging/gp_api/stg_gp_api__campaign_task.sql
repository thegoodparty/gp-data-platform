select
    id,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    title,
    description,
    cta,
    flow_type,
    week,
    `date`::timestamp_ntz as `date`,
    link,
    pro_required,
    is_default_task,
    deadline,
    default_ai_template_id,
    completed,
    campaign_id,
    update_history_id
from {{ source("gp_api", "campaign_task") }}
