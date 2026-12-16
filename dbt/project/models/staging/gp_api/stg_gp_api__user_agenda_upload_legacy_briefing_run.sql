select upload_id, run_id, failed
from {{ source("gp_api", "user_agenda_upload_legacy_briefing_run") }}
