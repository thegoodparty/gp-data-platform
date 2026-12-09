select synth_id, district_id, cast(n as int) as slot, gloss as quote, topic, office, run
from {{ source("resident_quotes", "pro_synthetic_glosses") }}
