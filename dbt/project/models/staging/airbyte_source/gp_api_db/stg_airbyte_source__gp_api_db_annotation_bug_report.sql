with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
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
