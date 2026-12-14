select district_id, event_date, text_type, topic_or_request_type as request_type
from {{ source("resident_quotes", "pro_users_examples_311_v2") }}
where district_id is not null
