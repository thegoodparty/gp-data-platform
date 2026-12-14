with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (
                `cost_usd`,
                `created_at`,
                `duration_seconds`,
                `resume_attempts`,
                `resume_scheduled_for`,
                `updated_at`
            ),
            cast(`cost_usd` as decimal(38, 10)) as `cost_usd`,
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`duration_seconds` as decimal(38, 10)) as `duration_seconds`,
            cast(`resume_attempts` as bigint) as `resume_attempts`,
            cast(`resume_scheduled_for` as timestamp_ntz) as `resume_scheduled_for`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
        from {{ source("gp_api", "experiment_run") }}
    ),
    renamed as (
        select
            {{ adapter.quote("run_id") }},
            {{ adapter.quote("experiment_type") }},
            {{ adapter.quote("stage") }},
            {{ adapter.quote("status") }},
            {{ adapter.quote("priority") }},
            {{ adapter.quote("data_quality") }},
            {{ adapter.quote("error") }},
            {{ adapter.quote("params") }},
            {{ adapter.quote("cost_usd") }},
            {{ adapter.quote("duration_seconds") }},
            {{ adapter.quote("resume_attempts") }},
            {{ adapter.quote("artifact_bucket") }},
            {{ adapter.quote("artifact_key") }},
            {{ adapter.quote("organization_slug") }},
            cast(`created_at` as timestamp) as `created_at`,
            cast(`updated_at` as timestamp) as `updated_at`,
            cast(`resume_scheduled_for` as timestamp) as `resume_scheduled_for`
        from source
    )
select *
from renamed
