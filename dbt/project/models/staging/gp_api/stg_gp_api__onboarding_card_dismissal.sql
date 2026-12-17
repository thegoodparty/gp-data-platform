select id, elected_office_id, card_key, dismissed_at::timestamp_ntz as dismissed_at
from {{ source("gp_api", "onboarding_card_dismissal") }}
