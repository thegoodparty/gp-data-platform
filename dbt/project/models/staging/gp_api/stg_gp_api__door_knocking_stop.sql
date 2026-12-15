with
    source as (
        select
            * except (`created_at`, `updated_at`),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
        from {{ source("gp_api", "door_knocking_stop") }}
    ),
    renamed as (
        select
            {{ adapter.quote("id") }},
            {{ adapter.quote("lat") }},
            {{ adapter.quote("lng") }},
            {{ adapter.quote("seq") }},
            {{ adapter.quote("created_at") }},
            {{ adapter.quote("leg_meters") }},
            {{ adapter.quote("updated_at") }},
            {{ adapter.quote("leg_seconds") }},
            {{ adapter.quote("display_address") }},
            {{ adapter.quote("door_knocking_turf_id") }}

        from source
    )
select *
from renamed
