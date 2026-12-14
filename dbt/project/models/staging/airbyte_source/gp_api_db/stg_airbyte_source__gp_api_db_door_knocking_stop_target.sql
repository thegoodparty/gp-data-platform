with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (`created_at`, `door_knocking_stop_id`, `id`, `updated_at`),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`door_knocking_stop_id` as bigint) as `door_knocking_stop_id`,
            cast(`id` as bigint) as `id`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
        from {{ source("gp_api", "door_knocking_stop_target") }}
    ),
    renamed as (
        select
            {{ adapter.quote("id") }},
            {{ adapter.quote("name") }},
            {{ adapter.quote("person_id") }},
            {{ adapter.quote("created_at") }},
            {{ adapter.quote("updated_at") }},
            {{ adapter.quote("address_key") }},
            {{ adapter.quote("door_knocking_stop_id") }}

        from source
    )
select *
from renamed
