with
    source as (select * from {{ source("gp_api", "race_opponent_research") }}),
    renamed as (
        select
            id,
            kind,
            run_id,
            status,
            attempts,
            campaign_id,
            opponent_name,
            election_candidacy_id,
            cast(`created_at` as timestamp) as `created_at`,
            cast(`updated_at` as timestamp) as `updated_at`,
            cast(`completed_at` as timestamp) as `completed_at`,
            cast(`last_viewed_at` as timestamp) as `last_viewed_at`
        from source
    )
select *
from renamed
