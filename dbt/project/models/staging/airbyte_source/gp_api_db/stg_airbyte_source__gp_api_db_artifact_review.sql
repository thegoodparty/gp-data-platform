with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (`created_at`, `updated_at`),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
        from {{ source("gp_api", "artifact_review") }}
    ),
    renamed as (
        select
            id,
            verdict,
            fail_reason,
            resource_id,
            resource_type,
            reviewer_email,
            reviewer_clerk_sub,
            cast(`created_at` as timestamp) as `created_at`,
            cast(`updated_at` as timestamp) as `updated_at`
        from source
    )
select *
from renamed
