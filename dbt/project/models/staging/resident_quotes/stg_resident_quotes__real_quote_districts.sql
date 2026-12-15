select quote_id, district_id, trim(gloss) as quote, is_source_district
from {{ source("resident_quotes", "real_quote_districts") }}
where district_id is not null and nullif(trim(gloss), '') is not null
