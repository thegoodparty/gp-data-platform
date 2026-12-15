select quote_id, cast(rank as int) as slot, trim(quote) as quote, topic
from {{ source("resident_quotes", "anytown_synthetic_quotes") }}
