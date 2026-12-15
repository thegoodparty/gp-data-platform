-- The verbatim quote is not selected: only the gloss reaches a built model.
select
    quote_id,
    source,
    text_type,
    split(user_ids, ';') as collected_for_user_ids,
    lat_fuzzed as lat,
    lon_fuzzed as lon
from {{ source("resident_quotes", "real_resident_quotes") }}
