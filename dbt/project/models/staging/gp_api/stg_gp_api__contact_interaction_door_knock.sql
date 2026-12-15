select
    id,
    note,
    manual,
    outcome,
    follow_up,
    person_id,
    source_id,
    will_vote,
    created_at::timestamp_ntz as created_at,
    occurred_at::timestamp_ntz as occurred_at,
    actor_user_id,
    support_answer,
    organization_slug
from {{ source("gp_api", "contact_interaction_door_knock") }}
