with
    source as (
        select
            * except (`created_at`, `deleted_at`, `updated_at`),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`deleted_at` as timestamp_ntz) as `deleted_at`,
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
