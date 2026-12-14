with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (
                `created_at`, `deleted_at`, `id`, `updated_at`, `voter_file_filter_id`
            ),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`deleted_at` as timestamp_ntz) as `deleted_at`,
            cast(`id` as bigint) as `id`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`,
            cast(`voter_file_filter_id` as bigint) as `voter_file_filter_id`
        from {{ source("gp_api", "door_knocking_turf") }}
    ),
    renamed as (
        select
            {{ adapter.quote("id") }},
            {{ adapter.quote("name") }},
            {{ adapter.quote("color") }},
            {{ adapter.quote("purpose") }},
            {{ adapter.quote("geo_poly") }},
            {{ adapter.quote("created_at") }},
            {{ adapter.quote("deleted_at") }},
            {{ adapter.quote("updated_at") }},
            {{ adapter.quote("voter_file_filter_id") }}

        from source
    )
select *
from renamed
