with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (
                `created_at`, `id`, `phone_banking_list_id`, `seq`, `sheet_index`
            ),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`id` as bigint) as `id`,
            cast(`phone_banking_list_id` as bigint) as `phone_banking_list_id`,
            cast(`seq` as bigint) as `seq`,
            cast(`sheet_index` as bigint) as `sheet_index`
        from {{ source("gp_api", "phone_banking_list_entry") }}
    ),
    renamed as (
        select
            {{ adapter.quote("id") }},
            {{ adapter.quote("seq") }},
            {{ adapter.quote("phone") }},
            {{ adapter.quote("created_at") }},
            {{ adapter.quote("sheet_index") }},
            {{ adapter.quote("phone_banking_list_id") }}

        from source
    )
select *
from renamed
