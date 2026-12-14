with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (`archived_at`, `created_at`, `rank`, `updated_at`),
            cast(`archived_at` as timestamp_ntz) as `archived_at`,
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`rank` as bigint) as `rank`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
        from {{ source("gp_api", "community_issue") }}
    ),
    renamed as (
        select
            {{ adapter.quote("id") }},
            {{ adapter.quote("organization_slug") }},
            {{ adapter.quote("list") }},
            {{ adapter.quote("rank") }},
            {{ adapter.quote("category") }},
            {{ adapter.quote("priority") }},
            {{ adapter.quote("title") }},
            {{ adapter.quote("summary") }},
            {{ adapter.quote("detail") }},
            {{ adapter.quote("last_refreshed_run_id") }},
            cast(`created_at` as timestamp) as `created_at`,
            cast(`updated_at` as timestamp) as `updated_at`,
            cast(`archived_at` as timestamp) as `archived_at`
        from source
    )
select *
from renamed
