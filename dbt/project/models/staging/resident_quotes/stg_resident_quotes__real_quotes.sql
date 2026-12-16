-- The full original comment is left out because it can name the speaker or
-- their address. Only the short, cleaned-up version is published, and it comes
-- from real_quote_districts.
select
    quote_id,
    source,
    text_type,
    split(user_ids, ';') as collected_for_user_ids,
    lat_fuzzed as lat,
    lon_fuzzed as lon
from {{ source("resident_quotes", "real_resident_quotes") }}
