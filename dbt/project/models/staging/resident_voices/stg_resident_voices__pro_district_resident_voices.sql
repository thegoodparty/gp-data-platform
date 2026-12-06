{{ config(materialized="ephemeral") }}

-- The ten columns product reads, and nothing else. The projection is explicit
-- because a hand-built source can gain a column without notice.
--
-- The source's user_ids and campaign_ids are both lists of the Pro users whose
-- campaigns sit in the district, not the resident who said the comment, so both
-- are dropped: the published table names no person.
--
-- Ephemeral: `quote` is free text, so a materialized view would expose the
-- sandbox table's text to every holder of SELECT on the staging schema. As a CTE
-- it exists only inside the mart.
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
