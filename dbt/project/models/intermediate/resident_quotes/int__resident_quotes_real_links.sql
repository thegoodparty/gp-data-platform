-- One row per real quote and district it falls in, for districts in scope.
--
-- A quote has one fuzzed point. It counts as placed in a district only when the
-- nearest voter home to that point is registered in the district, the check the
-- quote's own source district already passed upstream. A quote collected for
-- one district often also falls in a county or state that contains it, and
-- there the same check decides whether its pin can be shown.
--
-- The quote text stays out of this model, which sits in a broadly readable
-- schema; text_key, a hash of it, is enough to find duplicates. The restricted
-- mart joins the text back in.
--
-- Serve poll and Win text replies answer outreach a user sent. A reply to an
-- internal or test user's outreach is dropped.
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
        select distinct quote_id, state, lat, lon
        from links
        where lat is not null and lon is not null
    ),

    voter_homes as (
        select
            id as voter_id,
            state,
            cast(residence_addresses_latitude as double) as lat,
            cast(residence_addresses_longitude as double) as lon
        from {{ ref("gp_api_voters") }}
        where
            residence_addresses_latitude is not null
            and residence_addresses_longitude is not null
    ),

    -- About 300 m by 300 m around the point; a fuzzed point is the mean of
    -- nearby homes, so its nearest home is well inside that box.
    nearest_home as (
        select p.quote_id, h.voter_id
        from placed_points as p
        inner join
            voter_homes as h
            on h.state = p.state
            and h.lat between p.lat - 0.003 and p.lat + 0.003
            and h.lon between p.lon - 0.004 and p.lon + 0.004
        qualify
            row_number() over (
                partition by p.quote_id
                order by
                    pow(h.lat - p.lat, 2)
                    + pow((h.lon - p.lon) * cos(radians(p.lat)), 2),
                    h.voter_id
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
                else 'outside_district'
            end as location_status
        from links as l
        left join
            in_district as i
            on i.quote_id = l.quote_id
            and i.district_id = l.district_id
    )

-- Two quotes can gloss to the same words in one district. Keep the best one.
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
    -- The rule the app shows a real quote by.
    source != '311'
    and coalesce(tier, 9) != 4
    and location_status = 'verified_in_district' as is_map_eligible
from statused
qualify
    row_number() over (
        partition by district_id, text_key
        order by
            location_status = 'verified_in_district' desc,
            is_source_district desc,
            tier,
            quote_id
    )
    = 1
