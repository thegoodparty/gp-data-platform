select id, peerly_phone_list_id, person_id, phone
from {{ source("gp_api", "peerly_phone_list_recipient") }}
