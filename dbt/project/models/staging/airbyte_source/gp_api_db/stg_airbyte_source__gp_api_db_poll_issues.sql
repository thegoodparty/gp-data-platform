with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (`created_at`, `response_count`, `updated_at`),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`response_count` as bigint) as `response_count`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
        from {{ source("gp_api", "poll_issues") }}
    ),
    renamed as (
        select
            {{ adapter.quote("id") }},
            {{ adapter.quote("title") }},
            {{ adapter.quote("details") }},
            {{ adapter.quote("poll_id") }},
            {{ adapter.quote("summary") }},
            {{ adapter.quote("created_at") }},
            {{ adapter.quote("updated_at") }},
            {{ adapter.quote("response_count") }},
            {{ adapter.quote("representativeComments") }}

        from source
    )
select *
from renamed
