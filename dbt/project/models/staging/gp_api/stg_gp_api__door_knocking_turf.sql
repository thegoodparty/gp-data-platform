with
    source as (
        select
            * except (`created_at`, `deleted_at`, `updated_at`),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`deleted_at` as timestamp_ntz) as `deleted_at`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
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
