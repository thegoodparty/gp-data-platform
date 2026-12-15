with
    source as (
        select
            * except (`created_at`, `updated_at`),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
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
