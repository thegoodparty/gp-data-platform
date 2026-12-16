-- Joins the two quote tables back into the single-table shape gp-api already
-- reads, so the app can switch to it by changing RESIDENT_VOICES_TABLE, with no
-- code change. A real quote whose point lies outside this district gets no
-- point, so the map never drops a pin outside the district.
select
    l.quote_id,
    l.district_id,
    q.quote,
    q.is_synthetic,
    q.source,
    q.tier,
    l.display_rank,
    l.location_status,
    if(l.is_map_eligible or q.is_synthetic, q.lat, null) as lat_fuzzed,
    if(l.is_map_eligible or q.is_synthetic, q.lon, null) as lon_fuzzed
from {{ ref("gp_api_resident_quote_districts") }} as l
inner join {{ ref("gp_api_resident_quotes") }} as q on q.quote_id = l.quote_id
