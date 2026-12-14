with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (`created_at`, `id`, `outreach_social_id`),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`id` as bigint) as `id`,
            cast(`outreach_social_id` as bigint) as `outreach_social_id`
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
