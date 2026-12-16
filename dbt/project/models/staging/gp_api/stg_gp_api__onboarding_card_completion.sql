select id, elected_office_id, card_key, completed_at::timestamp_ntz as completed_at
from {{ source("gp_api", "onboarding_card_completion") }}
