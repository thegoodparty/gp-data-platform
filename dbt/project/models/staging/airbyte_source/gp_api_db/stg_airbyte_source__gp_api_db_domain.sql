with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (
                `created_at`,
                `id`,
                `price`,
                `registrant_verified_at`,
                `updated_at`,
                `website_id`
            ),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`id` as bigint) as `id`,
            cast(`price` as decimal(38, 10)) as `price`,
            cast(`registrant_verified_at` as timestamp_ntz) as `registrant_verified_at`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`,
            cast(`website_id` as bigint) as `website_id`
        from {{ source("gp_api", "domain") }}
    ),
    renamed as (
        select
            {{ adapter.quote("id") }},
            {{ adapter.quote("name") }},
            {{ adapter.quote("price") }},
            {{ adapter.quote("status") }},
            {{ adapter.quote("created_at") }},
            {{ adapter.quote("payment_id") }},
            {{ adapter.quote("updated_at") }},
            {{ adapter.quote("website_id") }},
            {{ adapter.quote("operation_id") }},
            {{ adapter.quote("email_forwarding_domain_id") }}

        from source
    )
select *
from renamed
