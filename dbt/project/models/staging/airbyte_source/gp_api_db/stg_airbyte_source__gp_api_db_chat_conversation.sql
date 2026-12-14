with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (`created_at`, `deleted_at`, `owner_user_id`, `updated_at`),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`deleted_at` as timestamp_ntz) as `deleted_at`,
            cast(`owner_user_id` as bigint) as `owner_user_id`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
        from {{ source("gp_api", "chat_conversation") }}
    ),
    renamed as (
        select
            id,
            scope,
            title,
            anchor,
            organization_slug,
            cast(`owner_user_id` as int) as `owner_user_id`,
            cast(`created_at` as timestamp) as `created_at`,
            cast(`updated_at` as timestamp) as `updated_at`,
            cast(`deleted_at` as timestamp) as `deleted_at`
        from source
    )
select *
from renamed
