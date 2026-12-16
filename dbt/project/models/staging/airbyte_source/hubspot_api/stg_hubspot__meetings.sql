-- Meeting-only properties (type, outcome, booking link) that the shared
-- engagements model does not carry. Kept separate so that model's frozen-feed
-- merge stays untouched. Lakeflow meetings only: the frozen feed has no type
-- or outcome.
with
    meetings as (
        select
            cast(hs_object_id as string) as id,
            nullif(trim(hs_activity_type), '') as meeting_type,
            nullif(trim(hs_meeting_outcome), '') as meeting_outcome,
            nullif(
                trim(cast(hs_meeting_created_from_link_id as string)), ''
            ) as meeting_link_id,
            nullif(trim(hs_meeting_source), '') as meeting_source,
            try_cast(hs_meeting_start_time as timestamp) as meeting_start_at,
            try_cast(hs_createdate as timestamp) as created_at,
            try_cast(hs_lastmodifieddate as timestamp) as updated_at
        from {{ source("hubspot", "meetings") }}
        where
            not coalesce(
                {{ cast_to_boolean("cast(hs_gdpr_deleted as string)") }}, false
            )
        qualify
            row_number() over (
                partition by hs_object_id order by hs_lastmodifieddate desc
            )
            = 1
    ),

    contacts as (
        select
            activity_id as id,
            from_json(contact_ids_json, 'array<string>') as contact_ids
        from {{ ref("int__hubspot_activity_contact_associations") }}
        where activity_type = 'MEETING'
    )

select m.*, c.contact_ids
from meetings as m
left join contacts as c on c.id = m.id
