with
    source as (
        select
            * except (`created_at`, `occurred_at`, `updated_at`),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`occurred_at` as timestamp_ntz) as `occurred_at`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
        from {{ source("gp_api", "contact_interaction_phone_banking") }}
    ),
    renamed as (
        select
            {{ adapter.quote("id") }},
            {{ adapter.quote("note") }},
            {{ adapter.quote("manual") }},
            {{ adapter.quote("outcome") }},
            {{ adapter.quote("follow_up") }},
            {{ adapter.quote("person_id") }},
            {{ adapter.quote("will_vote") }},
            {{ adapter.quote("created_at") }},
            {{ adapter.quote("updated_at") }},
            {{ adapter.quote("occurred_at") }},
            {{ adapter.quote("actor_user_id") }},
            {{ adapter.quote("support_answer") }},
            {{ adapter.quote("organization_slug") }},
            {{ adapter.quote("phone_banking_list_id") }}

        from source
    )
select *
from renamed
