select
    id,
    note,
    manual,
    outcome,
    follow_up,
    person_id,
    will_vote,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    occurred_at::timestamp_ntz as occurred_at,
    actor_user_id,
    support_answer,
    organization_slug,
    phone_banking_list_id
from {{ source("gp_api", "contact_interaction_phone_banking") }}
