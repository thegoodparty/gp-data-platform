with
    source as (
        select
            * except (`created_at`, `sent_at`, `updated_at`),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`sent_at` as timestamp_ntz) as `sent_at`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
        from {{ source("gp_api", "poll_individual_message") }}
    ),
    renamed as (
        select
            {{ adapter.quote("id") }},
            {{ adapter.quote("content") }},
            {{ adapter.quote("created_at") }},
            {{ adapter.quote("elected_office_id") }},
            {{ adapter.quote("is_opt_out") }},
            {{ adapter.quote("person_cell_phone") }},
            {{ adapter.quote("person_id") }},
            {{ adapter.quote("poll_id") }},
            {{ adapter.quote("outreach_id") }},
            {{ adapter.quote("sender") }},
            {{ adapter.quote("sent_at") }},
            {{ adapter.quote("updated_at") }}

        from source
    )
select *
from renamed
