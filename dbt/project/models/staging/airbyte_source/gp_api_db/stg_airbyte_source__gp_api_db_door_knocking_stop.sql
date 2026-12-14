with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (
                `created_at`,
                `door_knocking_turf_id`,
                `id`,
                `lat`,
                `leg_meters`,
                `leg_seconds`,
                `lng`,
                `seq`,
                `updated_at`
            ),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`door_knocking_turf_id` as bigint) as `door_knocking_turf_id`,
            cast(`id` as bigint) as `id`,
            cast(`lat` as decimal(38, 10)) as `lat`,
            cast(`leg_meters` as bigint) as `leg_meters`,
            cast(`leg_seconds` as bigint) as `leg_seconds`,
            cast(`lng` as decimal(38, 10)) as `lng`,
            cast(`seq` as bigint) as `seq`,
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
