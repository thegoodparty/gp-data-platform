-- Every district the Serve welcome can ask quotes for: the district of any
-- known position, plus the district a Win organization points at, which can be
-- an override the user picked that no position maps to.
with
    district_ids as (
        select district_id
        from {{ ref("m_election_api__position") }}
        where district_id is not null
        union
        select coalesce(override_district_id, district_id) as district_id
        from {{ ref("organizations") }}
        where coalesce(override_district_id, district_id) is not null
    )

select d.id as district_id, d.type as district_type, d.name as district_name, d.state
from district_ids as i
inner join {{ ref("m_people_api__district") }} as d on d.id = i.district_id
