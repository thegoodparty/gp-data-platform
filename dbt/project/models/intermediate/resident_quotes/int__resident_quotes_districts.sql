-- Every district the Serve welcome map might be asked about. Positions cover
-- most of them. Organizations are added because a user can override their
-- district with one that no position points at.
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
