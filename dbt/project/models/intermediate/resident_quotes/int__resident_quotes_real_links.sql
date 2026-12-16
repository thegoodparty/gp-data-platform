-- One row per real quote and each district it belongs to.
--
-- Each quote has one map point, moved slightly away from the speaker's home so
-- the home cannot be found. The upstream check only confirmed that point lies
-- in the district the quote was collected for. Here it is checked again for
-- every other district the quote is linked to, such as the county or state,
-- because a point near a boundary can fall outside them. We test a point by
-- finding the nearest voter home to it and asking whether that voter is
-- registered in the district, because we have no district boundary shapes.
--
-- The quote text is left out because this schema is readable by more people
-- than the mart. A hash of the words is enough to find duplicates.
--
-- Serve poll and Win text replies are answers to messages a user sent. If that
-- user is staff or a test account, the reply is not a real resident's, so it
-- is dropped.
with
    districts as (select * from {{ ref("int__resident_quotes_districts") }}),

    quotes as (select * from {{ ref("stg_resident_quotes__real_quotes") }}),

    ranks as (select * from {{ ref("stg_resident_quotes__real_quote_ranks") }}),

    internal_user_ids as (
        select cast(u.user_id as string) as user_id
        from {{ ref("users") }} as u
        inner join
            {{ ref("int__civics_internal_persons") }} as ip
            on ip.gp_person_id = u.gp_person_id
    ),

    internal_outreach_quotes as (
        select distinct r.quote_id
        from ranks as r
        inner join quotes as q on q.quote_id = r.quote_id
        inner join
            internal_user_ids as i on array_contains(r.outreach_user_ids, i.user_id)
        where q.source in ('serve_poll', 'win_text_reply')
    ),

    links as (
        select
            l.quote_id,
            l.district_id,
            {{ resident_quote_text_key("l.quote") }} as text_key,
            l.is_source_district,
            q.source,
            q.lat,
            q.lon,
            d.state,
            d.district_type,
            r.tier,
            r.event_date,
            r.topic
        from {{ ref("stg_resident_quotes__real_quote_districts") }} as l
        inner join districts as d on d.district_id = l.district_id
        inner join quotes as q on q.quote_id = l.quote_id
        inner join ranks as r on r.quote_id = l.quote_id
        left anti join internal_outreach_quotes as i on i.quote_id = l.quote_id
        where r.is_included
    ),

    placed_points as (
        select distinct quote_id, lat, lon
        from links
        where lat is not null and lon is not null
    ),

    -- The voters near each point. Matching on map cells (H3 hexagons with
    -- sides of about 175 m) makes this an exact-match join, so each point is
    -- compared with a few hundred homes instead of every home in its state. The
    -- point's own cell and two rings of neighbours reach at least 500 m in every
    -- direction. The point is an average of nearby homes, so its nearest home
    -- is always much closer than that.
    nearby_cells as (
        select
            p.quote_id,
            p.lat,
            p.lon,
            explode(h3_kring(h3_longlatash3(p.lon, p.lat, 9), 2)) as h3_r9
        from placed_points as p
    ),

    nearest_home as (
        select c.quote_id, v.id as voter_id, v.state as voter_state
        from nearby_cells as c
        inner join {{ ref("int__people_api__voter_h3") }} as h on h.h3_r9 = c.h3_r9
        inner join {{ ref("gp_api_voters") }} as v on v.id = h.voter_id
        qualify
            row_number() over (
                partition by c.quote_id
                order by
                    pow(
                        try_cast(v.residence_addresses_latitude as double) - c.lat,
                        2
                    ) + pow(
                        (try_cast(v.residence_addresses_longitude as double) - c.lon)
                        * cos(radians(c.lat)),
                        2
                    ),
                    v.id
            )
            = 1
    ),

    in_district as (
        select distinct n.quote_id, dv.district_id
        from nearest_home as n
        inner join
            {{ ref("m_people_api__districtvoter") }} as dv on dv.voter_id = n.voter_id
    ),

    statused as (
        select
            l.*,
            case
                when l.lat is null or l.lon is null
                then 'no_location'
                when i.quote_id is not null
                then 'verified_in_district'
                -- The district-voter table has no rows for states, so a state
                -- is checked by the nearest home's own state instead.
                when l.district_type = 'State' and n.voter_state = l.state
                then 'verified_in_district'
                else 'outside_district'
            end as location_status
        from links as l
        left join nearest_home as n on n.quote_id = l.quote_id
        left join
            in_district as i
            on i.quote_id = l.quote_id
            and i.district_id = l.district_id
    )

-- Two different comments can be shortened to the same words. Showing both in
-- one district would look like a copy, so keep only the best one, preferring
-- one the map can show.
select
    quote_id,
    district_id,
    text_key,
    source,
    tier,
    event_date,
    topic,
    is_source_district,
    location_status,
    lat,
    lon,
    -- The same rule gp-api uses to pick real quotes for the map. 311 rows are
    -- often just a request category, and tier 4 is someone asking for their own
    -- project, so neither reads as a resident's view. Keep this in step with
    -- pickResidentVoices in gp-api.
    source != '311'
    and coalesce(tier, 9) != 4
    and location_status = 'verified_in_district' as is_map_eligible
from statused
qualify
    row_number() over (
        partition by district_id, text_key
        order by
            is_map_eligible desc,
            location_status = 'verified_in_district' desc,
            is_source_district desc,
            coalesce(tier, 9),
            quote_id
    )
    = 1
