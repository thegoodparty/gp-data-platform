select ordinance_code_record_id, ordinal, title, `number`
from {{ source("gp_api", "ordinance_code_toc_entry") }}
