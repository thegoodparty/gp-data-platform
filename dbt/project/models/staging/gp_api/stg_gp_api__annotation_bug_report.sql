with
    source as (
        select
            * except (`submitted_at`),
            cast(`submitted_at` as timestamp_ntz) as `submitted_at`
        from {{ source("gp_api", "annotation_bug_report") }}
    ),
    renamed as (
        select id, description, cast(`submitted_at` as timestamp) as `submitted_at`
        from source
    )
select *
from renamed
