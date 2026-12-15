with
    source as (
        select
            * except (`created_at`), cast(`created_at` as timestamp_ntz) as `created_at`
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
