select
    id,
    scope,
    title,
    anchor,
    organization_slug,
    owner_user_id,
    created_at::timestamp as created_at,
    updated_at::timestamp as updated_at,
    deleted_at::timestamp as deleted_at
from {{ source("gp_api", "chat_conversation") }}
