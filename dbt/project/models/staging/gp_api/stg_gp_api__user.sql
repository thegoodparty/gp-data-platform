with
    source as (
        select
            * except (`created_at`, `updated_at`),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
        from {{ source("gp_api", "user") }}
    ),
    renamed as (
        select
            {{ adapter.quote("id") }},
            {{ adapter.quote("zip") }},
            {{ adapter.quote("name") }},
            {{ adapter.quote("email") }},
            {{ adapter.quote("phone") }},
            {{ adapter.quote("avatar") }},
            {{ adapter.quote("last_name") }},
            {{ adapter.quote("meta_data") }},
            {{ adapter.quote("meta_data") }}:hubspotid::string as hubspot_contact_id,
            {{ adapter.quote("meta_data") }}:customerid::string as stripe_customer_id,
            {{ adapter.quote("created_at") }},
            {{ adapter.quote("first_name") }},
            {{ adapter.quote("updated_at") }},
            {{ adapter.quote("has_password") }}

        from source
    )
select *
from renamed
where {{ dsar_first_party_not_suppressed("id", "gp_api_user_id", "email", "phone") }}
