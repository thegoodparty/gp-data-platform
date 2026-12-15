with
    source as (
        select
            * except (`created_at`), cast(`created_at` as timestamp_ntz) as `created_at`
        from {{ source("gp_api", "website_view") }}
    ),
    renamed as (
        select
            {{ adapter.quote("id") }},
            {{ adapter.quote("created_at") }},
            {{ adapter.quote("visitor_id") }},
            {{ adapter.quote("website_id") }}

        from source
    )
select *
from renamed
