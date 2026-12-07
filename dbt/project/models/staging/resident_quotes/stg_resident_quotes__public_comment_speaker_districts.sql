select distinct lalvoterid, district_id
from {{ source("resident_quotes", "pcn_speaker_districts") }}
where lalvoterid is not null and district_id is not null
