with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (`created_at`, `id`, `phone_banking_list_entry_id`, `updated_at`),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`id` as bigint) as `id`,
            cast(
                `phone_banking_list_entry_id` as bigint
            ) as `phone_banking_list_entry_id`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
        from {{ source("gp_api", "phone_banking_list_entry_person") }}
    ),
    renamed as (
        select
            {{ adapter.quote("id") }},
            {{ adapter.quote("name") }},
            {{ adapter.quote("person_id") }},
            {{ adapter.quote("created_at") }},
            {{ adapter.quote("first_name") }},
            {{ adapter.quote("updated_at") }},
            {{ adapter.quote("phone_banking_list_entry_id") }}

        from source
    )
select *
from renamed
