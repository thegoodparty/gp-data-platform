with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (
                `created_at`, `id`, `sheet_count`, `updated_at`, `voter_file_filter_id`
            ),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`id` as bigint) as `id`,
            cast(`sheet_count` as bigint) as `sheet_count`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`,
            cast(`voter_file_filter_id` as bigint) as `voter_file_filter_id`
        from {{ source("gp_api", "phone_banking_list") }}
    ),
    renamed as (
        select
            {{ adapter.quote("id") }},
            {{ adapter.quote("name") }},
            {{ adapter.quote("script") }},
            {{ adapter.quote("purpose") }},
            {{ adapter.quote("created_at") }},
            {{ adapter.quote("updated_at") }},
            {{ adapter.quote("sheet_count") }},
            {{ adapter.quote("organization_slug") }},
            {{ adapter.quote("voter_file_filter_id") }}

        from source
    )
select *
from renamed
