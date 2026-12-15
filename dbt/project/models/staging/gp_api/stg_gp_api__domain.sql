with
    source as (
        select
            * except (`created_at`, `price`, `registrant_verified_at`, `updated_at`),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`price` as decimal(12, 2)) as `price`,
            cast(`registrant_verified_at` as timestamp_ntz) as `registrant_verified_at`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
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
