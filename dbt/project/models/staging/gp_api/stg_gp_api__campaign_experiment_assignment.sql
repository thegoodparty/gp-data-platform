with
    source as (
        select
            * except (`created_at`, `updated_at`),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
        from {{ source("gp_api", "campaign_experiment_assignment") }}
    ),
    renamed as (
        select
            {{ adapter.quote("id") }},
            {{ adapter.quote("campaign_id") }},
            {{ adapter.quote("flag_key") }},
            {{ adapter.quote("arm") }},
            {{ adapter.quote("owner_user_id") }},
            {{ adapter.quote("created_at") }},
            {{ adapter.quote("updated_at") }}
        from source
    )
select *
from renamed
