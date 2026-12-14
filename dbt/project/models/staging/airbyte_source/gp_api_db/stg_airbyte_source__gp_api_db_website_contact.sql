with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (`created_at`, `id`, `updated_at`, `website_id`),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`id` as bigint) as `id`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`,
            cast(`website_id` as bigint) as `website_id`
        from {{ source("gp_api", "website_contact") }}
    ),
    renamed as (
        select
            {{ adapter.quote("id") }},
            {{ adapter.quote("name") }},
            {{ adapter.quote("email") }},
            {{ adapter.quote("phone") }},
            {{ adapter.quote("message") }},
            {{ adapter.quote("created_at") }},
            {{ adapter.quote("updated_at") }},
            {{ adapter.quote("website_id") }},
            {{ adapter.quote("sms_consent") }}

        from source
    )
select *
from renamed
