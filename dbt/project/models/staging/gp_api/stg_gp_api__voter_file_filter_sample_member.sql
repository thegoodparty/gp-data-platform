select id, created_at::timestamp_ntz as created_at, voter_file_filter_id, person_id
from {{ source("gp_api", "voter_file_filter_sample_member") }}
