with
    source as (
        select
            * except (`created_at`), cast(`created_at` as timestamp_ntz) as `created_at`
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
            {{ adapter.quote("p_treatment") }},
            {{ adapter.quote("assigned_for_district_id") }},
            {{ adapter.quote("assigned_for_campaign_id") }},
            {{ adapter.quote("landlines_at_assignment") }},
            {{ adapter.quote("created_at") }}
        from source
    )
select *
from renamed
