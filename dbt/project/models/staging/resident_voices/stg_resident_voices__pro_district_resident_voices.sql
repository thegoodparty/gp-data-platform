-- The ten columns product reads, and nothing else: the speaker's user and
-- campaign ids, the topic and event date, and the district's name, type and
-- state never reach a dbt-built relation. The projection is explicit because a
-- hand-built source can gain a column without notice.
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
-- user_ids is read here and never selected: a person who asked for deletion
-- should not still have their comment served by the product.
where {{ dsar_not_suppressed("user_ids", "gp_api_user_id") }}
