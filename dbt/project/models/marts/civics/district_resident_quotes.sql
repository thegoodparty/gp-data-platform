-- Resident quotes for the Win-to-Serve onboarding map, one row per quote. The
-- map shows up to 6 per district, real quotes first and synthetic ones filling
-- the rest. Synthetic quotes must be labeled as such wherever they appear.
with
    districts as (
        select district_id, district_type, district_name, state, campaign_ids
        from {{ ref("int__resident_quotes_district_coverage") }}
    ),

    ranked as (
        select
            q.*,
            row_number() over (
                partition by q.district_id, q.is_synthetic
                order by q.tier, q.event_date desc, q.slot, q.quote_id
            ) as display_rank,
            if(
                q.is_map_eligible,
                row_number() over (
                    partition by q.district_id, q.is_map_eligible
                    order by
                        q.is_synthetic, q.tier, q.event_date desc, q.slot, q.quote_id
                ),
                null
            ) as map_rank
        from {{ ref("int__resident_quotes_quotes") }} as q
    )

select
    r.quote_id,
    r.district_id,
    d.district_type,
    d.district_name,
    d.state,
    d.campaign_ids,
    r.is_synthetic,
    r.quote,
    r.topic,
    r.source,
    r.tier,
    r.event_date,
    r.location_status,
    r.lat,
    r.lon,
    r.display_rank,
    r.map_rank,
    coalesce(r.map_rank <= 6, false) as is_on_map
from ranked as r
inner join districts as d on d.district_id = r.district_id
