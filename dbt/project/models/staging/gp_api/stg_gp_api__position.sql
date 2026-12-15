with
    source as (
        select
            * except (`created_at`, `updated_at`),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
        from {{ source("gp_api", "position") }}
    ),
    renamed as (
        select
            {{ adapter.quote("id") }},
            {{ adapter.quote("name") }},
            {{ adapter.quote("created_at") }},
            {{ adapter.quote("updated_at") }},
            {{ adapter.quote("top_issue_id") }}

        from source
    )
select *
from renamed
