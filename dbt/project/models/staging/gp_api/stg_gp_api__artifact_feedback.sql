with
    source as (
        select
            * except (`created_at`, `updated_at`),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
        from {{ source("gp_api", "artifact_feedback") }}
    ),
    renamed as (
        select
            id,
            comment,
            feedback,
            artifact_id,
            briefing_id,
            artifact_type,
            organization_slug,
            cast(`submitter_user_id` as int) as `submitter_user_id`,
            cast(`created_at` as timestamp) as `created_at`,
            cast(`updated_at` as timestamp) as `updated_at`
        from source
    )
select *
from renamed
