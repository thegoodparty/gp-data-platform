with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (`created_at`, `updated_at`),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
        from {{ source("gp_api", "meeting_briefing") }}
    ),
    renamed as (
        select
            id,
            artifact,
            artifact_key,
            artifact_bucket,
            meeting_time,
            meeting_timezone,
            elected_office_id,
            experiment_run_id,
            agent_run_id,
            cast(`meeting_date` as date) as `meeting_date`,
            cast(`created_at` as timestamp) as `created_at`,
            cast(`updated_at` as timestamp) as `updated_at`
        from source
    )
select *
from renamed
