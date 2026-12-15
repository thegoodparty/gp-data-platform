with
    source as (select * from {{ source("gp_api", "race_opponent_summary") }}),
    renamed as (
        select
            id,
            run_id,
            sections,
            campaign_id,
            opponent_name,
            cast(`created_at` as timestamp) as `created_at`,
            cast(`updated_at` as timestamp) as `updated_at`
        from source
    )
select *
from renamed
