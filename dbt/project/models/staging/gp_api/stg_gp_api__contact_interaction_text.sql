with
    source as (
        select
            * except (`created_at`, `occurred_at`, `opted_out_at`, `responded_at`),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`occurred_at` as timestamp_ntz) as `occurred_at`,
            cast(`opted_out_at` as timestamp_ntz) as `opted_out_at`,
            cast(`responded_at` as timestamp_ntz) as `responded_at`
        from {{ source("gp_api", "contact_interaction_text") }}
    ),
    renamed as (
        select
            {{ adapter.quote("id") }},
            {{ adapter.quote("note") }},
            {{ adapter.quote("manual") }},
            {{ adapter.quote("person_id") }},
            {{ adapter.quote("created_at") }},
            {{ adapter.quote("occurred_at") }},
            {{ adapter.quote("outreach_id") }},
            {{ adapter.quote("opted_out_at") }},
            {{ adapter.quote("responded_at") }},
            {{ adapter.quote("source_event_id") }},
            {{ adapter.quote("organization_slug") }}

        from source
    )
select *
from renamed
