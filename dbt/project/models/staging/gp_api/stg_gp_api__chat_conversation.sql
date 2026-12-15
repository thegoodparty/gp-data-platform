with
    source as (select * from {{ source("gp_api", "chat_conversation") }}),
    renamed as (
        select
            id,
            scope,
            title,
            anchor,
            organization_slug,
            `owner_user_id`,
            cast(`created_at` as timestamp) as `created_at`,
            cast(`updated_at` as timestamp) as `updated_at`,
            cast(`deleted_at` as timestamp) as `deleted_at`
        from source
    )
select *
from renamed
