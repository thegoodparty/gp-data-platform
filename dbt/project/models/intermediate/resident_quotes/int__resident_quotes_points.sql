-- One published map point per quote location, never a real home. A point is the
-- mean of the 5 nearest distinct in-district homes at least 20 m from its origin,
-- and is verified when the nearest home of any district to it belongs to the
-- district. Origins are the speaker's home for real quotes and seeded random
-- in-district homes for synthetic ones. Only verified points carry coordinates.
with
    pro_districts as (
        select distinct district_id, state
        from {{ ref("int__resident_quotes_pro_win_campaigns") }}
        where district_id is not null
    ),

    voter_homes as (
        select
            id as voter_id,
            state,
            round(cast(residence_addresses_latitude as double), 6) as lat,
            round(cast(residence_addresses_longitude as double), 6) as lon
        from {{ ref("gp_api_voters") }}
        where
            residence_addresses_latitude is not null
            and residence_addresses_longitude is not null
    ),

    district_voter_homes as (
        select dv.district_id, h.voter_id, h.lat, h.lon
        from {{ ref("m_people_api__districtvoter") }} as dv
        inner join pro_districts as d on d.district_id = dv.district_id
        inner join voter_homes as h on h.voter_id = dv.voter_id
    ),

    district_home_locations as (
        select distinct district_id, lat, lon from district_voter_homes
    ),

    -- The hash seed is fixed so a district keeps its pins from run to run.
    synthetic_origins as (
        select
            district_id,
            lat,
            lon,
            row_number() over (
                partition by district_id order by xxhash64(lat, lon, '7')
            ) as seed_rank
        from district_home_locations
        qualify seed_rank <= 9
    ),

    origins as (
        select
            p.gloss_id as point_id,
            'real' as point_kind,
            p.district_id,
            cast(null as int) as seed_rank,
            p.lat,
            p.lon
        from {{ ref("stg_resident_quotes__real_gloss_points") }} as p left
        semi join pro_districts as d on d.district_id = p.district_id
        union all
        select
            concat(district_id, '_', seed_rank) as point_id,
            'synthetic' as point_kind,
            district_id,
            seed_rank,
            lat,
            lon
        from synthetic_origins
    ),

    neighbor_candidates as (
        select
            o.point_id,
            h.lat,
            h.lon,
            sqrt(
                pow((h.lat - o.lat) * 111320, 2)
                + pow((h.lon - o.lon) * 111320 * cos(radians(o.lat)), 2)
            ) as distance_m
        from origins as o
        inner join
            district_home_locations as h
            on h.district_id = o.district_id
            and h.lat between o.lat - 0.01 and o.lat + 0.01
            and h.lon between o.lon - 0.013 and o.lon + 0.013
    ),

    -- 20 m keeps the origin home, and anyone sharing its address, out of the mean.
    neighbors as (
        select point_id, lat, lon
        from neighbor_candidates
        where distance_m >= 20
        qualify row_number() over (partition by point_id order by distance_m) <= 5
    ),

    fuzzed as (
        select
            o.point_id,
            o.point_kind,
            o.district_id,
            o.seed_rank,
            o.lat as origin_lat,
            o.lon as origin_lon,
            avg(n.lat) as lat_fuzzed,
            avg(n.lon) as lon_fuzzed,
            count(n.lat) as n_neighbors
        from origins as o
        left join neighbors as n on n.point_id = o.point_id
        group by all
    ),

    -- Real origins are checked too: a public comment speaker often lives outside
    -- the district whose meeting they spoke at.
    probes as (
        select
            point_id,
            'fuzzed' as probe,
            district_id,
            lat_fuzzed as lat,
            lon_fuzzed as lon
        from fuzzed
        where lat_fuzzed is not null
        union all
        select
            point_id,
            'origin' as probe,
            district_id,
            origin_lat as lat,
            origin_lon as lon
        from fuzzed
        where point_kind = 'real'
    ),

    nearest_homes as (
        select
            p.point_id,
            p.probe,
            p.district_id,
            h.voter_id,
            pow((h.lat - p.lat) * 111320, 2)
            + pow((h.lon - p.lon) * 111320 * cos(radians(p.lat)), 2) as distance_sq
        from probes as p
        inner join pro_districts as d on d.district_id = p.district_id
        inner join
            voter_homes as h
            on h.state = d.state
            and h.lat between p.lat - 0.003 and p.lat + 0.003
            and h.lon between p.lon - 0.004 and p.lon + 0.004
        qualify
            row_number() over (
                partition by p.point_id, p.probe order by distance_sq, h.voter_id
            )
            = 1
    ),

    checks as (
        select
            n.point_id, n.probe, dvh.voter_id is not null as is_nearest_home_in_district
        from nearest_homes as n
        left join
            district_voter_homes as dvh
            on dvh.voter_id = n.voter_id
            and dvh.district_id = n.district_id
    ),

    statused as (
        select
            f.point_id,
            f.point_kind,
            f.district_id,
            f.seed_rank,
            f.n_neighbors,
            f.lat_fuzzed,
            f.lon_fuzzed,
            case
                when f.point_kind = 'real' and not origin.is_nearest_home_in_district
                then 'outside_district'
                when f.lat_fuzzed is null
                then 'no_neighbors'
                when fuzzed.is_nearest_home_in_district
                then 'verified_in_district'
                else 'unverified'
            end as location_status
        from fuzzed as f
        left join
            checks as origin on origin.point_id = f.point_id and origin.probe = 'origin'
        left join
            checks as fuzzed on fuzzed.point_id = f.point_id and fuzzed.probe = 'fuzzed'
    )

select
    point_id,
    point_kind,
    district_id,
    seed_rank,
    n_neighbors,
    location_status,
    if(location_status = 'verified_in_district', lat_fuzzed, null) as lat,
    if(location_status = 'verified_in_district', lon_fuzzed, null) as lon
from statused
