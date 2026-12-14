select cid as comment_id, lalvoterid, meeting_date, place as meeting_place, gov_body
from {{ source("resident_quotes", "pcn_comment_topics") }}
where speaker_found and lalvoterid is not null
