with
    source as (select * from {{ source("gp_api", "annotation_bug_report") }}),
    renamed as (
        select id, description, cast(`submitted_at` as timestamp) as `submitted_at`
        from source
    )
select *
from renamed
