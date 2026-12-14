with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (
                `assigned_for_campaign_id`,
                `created_at`,
                `id`,
                `landlines_at_assignment`,
                `p_treatment`
            ),
            cast(`assigned_for_campaign_id` as bigint) as `assigned_for_campaign_id`,
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`id` as bigint) as `id`,
            cast(`landlines_at_assignment` as bigint) as `landlines_at_assignment`,
            cast(`p_treatment` as decimal(38, 10)) as `p_treatment`
        from {{ source("gp_api", "robocall_experiment_precinct") }}
    ),
    renamed as (
        select
            {{ adapter.quote("id") }},
            {{ adapter.quote("experiment_key") }},
            {{ adapter.quote("state") }},
            {{ adapter.quote("county") }},
            {{ adapter.quote("precinct") }},
            {{ adapter.quote("arm") }},
            -- a float in gp-api; Airbyte lands it as decimal
            cast(`p_treatment` as double) as `p_treatment`,
            {{ adapter.quote("assigned_for_district_id") }},
            {{ adapter.quote("assigned_for_campaign_id") }},
            {{ adapter.quote("landlines_at_assignment") }},
            {{ adapter.quote("created_at") }}
        from source
    )
select *
from renamed
