with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (`actor_user_id`, `created_at`, `occurred_at`, `outreach_id`),
            cast(`actor_user_id` as bigint) as `actor_user_id`,
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`occurred_at` as timestamp_ntz) as `occurred_at`,
            cast(`outreach_id` as bigint) as `outreach_id`
        from {{ source("gp_api", "contact_interaction_door_knock") }}
    ),
    renamed as (
        select
            {{ adapter.quote("id") }},
            {{ adapter.quote("note") }},
            {{ adapter.quote("manual") }},
            {{ adapter.quote("outcome") }},
            {{ adapter.quote("follow_up") }},
            {{ adapter.quote("person_id") }},
            {{ adapter.quote("source_id") }},
            {{ adapter.quote("will_vote") }},
            {{ adapter.quote("created_at") }},
            {{ adapter.quote("occurred_at") }},
            {{ adapter.quote("actor_user_id") }},
            {{ adapter.quote("support_answer") }},
            {{ adapter.quote("organization_slug") }}

        from source
    )
select *
from renamed
