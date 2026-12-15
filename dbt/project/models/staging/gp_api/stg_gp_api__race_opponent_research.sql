with
    source as (
        select
            * except (`completed_at`, `created_at`, `last_viewed_at`, `updated_at`),
            cast(`completed_at` as timestamp_ntz) as `completed_at`,
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`last_viewed_at` as timestamp_ntz) as `last_viewed_at`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
        from {{ source("gp_api", "race_opponent_research") }}
    ),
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
