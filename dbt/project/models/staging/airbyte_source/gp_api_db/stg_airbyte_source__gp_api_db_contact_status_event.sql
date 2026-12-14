with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (`actor_user_id`, `created_at`),
            cast(`actor_user_id` as bigint) as `actor_user_id`,
            cast(`created_at` as timestamp_ntz) as `created_at`
        from {{ source("gp_api", "contact_status_event") }}
    ),
    renamed as (
        select
            {{ adapter.quote("id") }},
            {{ adapter.quote("field") }},
            {{ adapter.quote("source") }},
            {{ adapter.quote("to_value") }},
            {{ adapter.quote("person_id") }},
            {{ adapter.quote("source_id") }},
            {{ adapter.quote("created_at") }},
            {{ adapter.quote("from_value") }},
            {{ adapter.quote("actor_user_id") }},
            {{ adapter.quote("organization_slug") }}

        from source
    )
select *
from renamed
