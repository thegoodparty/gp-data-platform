-- Pro Win campaigns that need resident quotes for their district: the trigger
-- set for the onboarding map. A campaign whose owner is internal is dropped.
with
    pro_campaigns as (
        select campaign_id, user_id
        from {{ ref("campaigns") }}
        where is_latest_version and is_pro and not is_demo
    ),

    internal_users as (
        select u.user_id
        from {{ ref("users") }} as u
        inner join
            {{ ref("int__civics_internal_persons") }} as ip
            on ip.gp_person_id = u.gp_person_id
    ),

    win_organizations as (
        -- The override is the district the user picked when the matched one was wrong.
        select campaign_id, coalesce(override_district_id, district_id) as district_id
        from {{ ref("organizations") }}
        where campaign_id is not null
    ),

    districts as (
        select id as district_id, type as district_type, name as district_name, state
        from {{ ref("m_people_api__district") }}
    )

select
    c.campaign_id, c.user_id, o.district_id, d.district_type, d.district_name, d.state
from pro_campaigns as c
left anti join internal_users as iu on iu.user_id = c.user_id
left join win_organizations as o on o.campaign_id = c.campaign_id
left join districts as d on d.district_id = o.district_id
