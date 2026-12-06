-- The research table's eighteen columns cut to the ten gp-api reads, so the
-- speaker's user and campaign ids, the topic and event date, and the district's
-- name, type and state stop here instead of reaching a dbt-built relation.
-- Names and types are the source's, unchanged: gp-api binds them by name.
select
    district_id,
    quote_id,
    quote,
    is_synthetic,
    source,
    tier,
    display_rank,
    location_status,
    lat_fuzzed,
    lon_fuzzed
from {{ source("resident_voices", "pro_district_resident_voices") }}
