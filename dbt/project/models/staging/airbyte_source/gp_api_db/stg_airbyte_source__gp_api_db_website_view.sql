with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (`created_at`, `id`, `website_id`),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`id` as bigint) as `id`,
            cast(`website_id` as bigint) as `website_id`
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
