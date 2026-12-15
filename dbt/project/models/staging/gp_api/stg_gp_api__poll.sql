with
    source as (
        select
            * except (
                `completed_date`,
                `created_at`,
                `estimatedCompletionDate`,
                `scheduled_date`,
                `updated_at`
            ),
            cast(`completed_date` as timestamp_ntz) as `completed_date`,
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(
                `estimatedCompletionDate` as timestamp_ntz
            ) as `estimatedCompletionDate`,
            cast(`scheduled_date` as timestamp_ntz) as `scheduled_date`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
        from {{ source("gp_api", "poll") }}
    ),
    renamed as (
        select
            {{ adapter.quote("id") }},
            {{ adapter.quote("name") }},
            {{ adapter.quote("image_url") }},
            {{ adapter.quote("confidence") }},
            {{ adapter.quote("created_at") }},
            {{ adapter.quote("updated_at") }},
            {{ adapter.quote("is_completed") }},
            {{ adapter.quote("completed_date") }},
            {{ adapter.quote("response_count") }},
            {{ adapter.quote("scheduled_date") }},
            {{ adapter.quote("message_content") }},
            {{ adapter.quote("elected_office_id") }},
            {{ adapter.quote("targetAudienceSize") }},
            {{ adapter.quote("estimatedCompletionDate") }}

        from source
    )
select *
from renamed
