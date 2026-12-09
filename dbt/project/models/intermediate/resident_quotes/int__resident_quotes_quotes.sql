-- Every quote for a Pro Win district with its map point. A real quote goes on
-- the map only if it is a resident's own words about the district (not a bare
-- 311 category, not an applicant asking for their own project) and its pin is
-- verified. Synthetic quotes take the district's verified seeded pins in order.
with
    pro_districts as (
        select distinct district_id
        from {{ ref("int__resident_quotes_pro_win_campaigns") }}
        where district_id is not null
    ),

    points as (select * from {{ ref("int__resident_quotes_points") }}),

    real_quotes as (
        select
            g.gloss_id as quote_id,
            false as is_synthetic,
            g.district_id,
            g.quote,
            g.topic,
            g.source,
            g.tier,
            g.event_date,
            cast(null as int) as slot,
            coalesce(p.location_status, 'no_location') as location_status,
            p.lat,
            p.lon,
            coalesce(
                g.source != '311'
                and g.tier != 4
                and p.location_status = 'verified_in_district',
                false
            ) as is_map_eligible
        from {{ ref("stg_resident_quotes__real_glosses") }} as g left
        semi join pro_districts as d on d.district_id = g.district_id
        left join points as p on p.point_id = g.gloss_id and p.point_kind = 'real'
        where g.is_included
    ),

    synthetic_slots as (
        select
            s.*,
            row_number() over (
                partition by s.district_id order by s.slot, s.synth_id
            ) as slot_order
        from {{ ref("stg_resident_quotes__synthetic_quotes") }} as s left
        semi join pro_districts as d on d.district_id = s.district_id
    ),

    verified_seeds as (
        select
            district_id,
            lat,
            lon,
            row_number() over (
                partition by district_id order by seed_rank
            ) as seed_order
        from points
        where point_kind = 'synthetic' and location_status = 'verified_in_district'
    ),

    synthetic_quotes as (
        select
            s.synth_id as quote_id,
            true as is_synthetic,
            s.district_id,
            s.quote,
            s.topic,
            'synthetic' as source,
            cast(null as int) as tier,
            cast(null as date) as event_date,
            s.slot,
            if(v.lat is null, 'no_location', 'verified_in_district') as location_status,
            v.lat,
            v.lon,
            v.lat is not null as is_map_eligible
        from synthetic_slots as s
        left join
            verified_seeds as v
            on v.district_id = s.district_id
            and v.seed_order = s.slot_order
    )

select *
from real_quotes
union all
select *
from synthetic_quotes
