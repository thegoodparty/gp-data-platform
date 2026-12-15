with
    source as (
        select
            * except (`created_at`), cast(`created_at` as timestamp_ntz) as `created_at`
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
