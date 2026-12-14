with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (`campaign_id`, `created_at`, `id`, `rewrite_count`, `updated_at`),
            cast(`campaign_id` as bigint) as `campaign_id`,
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`id` as bigint) as `id`,
            cast(`rewrite_count` as bigint) as `rewrite_count`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
        from {{ source("gp_api", "campaign_story") }}
    ),
    renamed as (
        select
            id,
            campaign_id,
            background,
            rewrite_count,
            cast(`created_at` as timestamp) as `created_at`,
            cast(`updated_at` as timestamp) as `updated_at`
        from source
    )
select *
from renamed
