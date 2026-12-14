with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (`campaign_id`, `created_at`, `id`, `updated_at`),
            cast(`campaign_id` as bigint) as `campaign_id`,
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`id` as bigint) as `id`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
        from {{ source("gp_api", "race_opponent_summary") }}
    ),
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
