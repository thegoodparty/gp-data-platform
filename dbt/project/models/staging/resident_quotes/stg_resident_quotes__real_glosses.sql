select
    gloss_id,
    district_id,
    gloss as quote,
    topic,
    source,
    text_type,
    tier,
    event_date,
    include = 'yes' as is_included,
    exclude_reason
from {{ source("resident_quotes", "pro_users_example_glosses") }}
