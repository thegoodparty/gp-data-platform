with
    source as (
        select
            * except (`created_at`), cast(`created_at` as timestamp_ntz) as `created_at`
        from {{ source("gp_api", "outreach_social_asset") }}
    ),
    renamed as (
        select
            {{ adapter.quote("id") }},
            {{ adapter.quote("outreach_social_id") }},
            {{ adapter.quote("created_at") }},
            {{ adapter.quote("platform") }},
            {{ adapter.quote("kind") }},
            {{ adapter.quote("text") }},
            {{ adapter.quote("caption") }}
        from source
    )
select *
from renamed
