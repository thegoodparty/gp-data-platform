with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (
                `attempts`,
                `campaign_id`,
                `completed_at`,
                `created_at`,
                `id`,
                `last_viewed_at`,
                `updated_at`
            ),
            cast(`attempts` as bigint) as `attempts`,
            cast(`campaign_id` as bigint) as `campaign_id`,
            cast(`completed_at` as timestamp_ntz) as `completed_at`,
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`id` as bigint) as `id`,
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
