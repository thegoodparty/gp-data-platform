with
    source as (select * from {{ source("gp_api", "annotation_note") }}),
    renamed as (
        select
            id,
            body,
            cast(`created_at` as timestamp) as `created_at`,
            cast(`updated_at` as timestamp) as `updated_at`
        from source
    )
select *
from renamed
