with
    source as (select * from {{ source("gp_api", "race_opponent_standout_action") }}),
    renamed as (
        select
            id,
            body,
            issue,
            {{ adapter.quote("order") }},
            title,
            run_id,
            campaign_id,
            sms_message,
            opponent_name,
            cast(`created_at` as timestamp) as `created_at`,
            cast(`updated_at` as timestamp) as `updated_at`
        from source
    )
select *
from renamed
