-- The shape gp-api's resident voices read expects: one row per quote and
-- district, filtered by district_id. Point RESIDENT_VOICES_TABLE here.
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
