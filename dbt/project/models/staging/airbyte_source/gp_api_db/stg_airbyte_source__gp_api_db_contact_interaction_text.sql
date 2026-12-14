with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (
                `created_at`,
                `occurred_at`,
                `opted_out_at`,
                `outreach_id`,
                `responded_at`
            ),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`occurred_at` as timestamp_ntz) as `occurred_at`,
            cast(`opted_out_at` as timestamp_ntz) as `opted_out_at`,
            cast(`outreach_id` as bigint) as `outreach_id`,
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
