with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (
                `campaign_id`,
                `created_at`,
                `id`,
                `order`,
                `position_id`,
                `top_issue_id`,
                `updated_at`
            ),
            cast(`campaign_id` as bigint) as `campaign_id`,
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`id` as bigint) as `id`,
            cast(`order` as bigint) as `order`,
            cast(`position_id` as bigint) as `position_id`,
            cast(`top_issue_id` as bigint) as `top_issue_id`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
        from {{ source("gp_api", "campaign_position") }}
    ),
    renamed as (
        select
            {{ adapter.quote("id") }},
            {{ adapter.quote("order") }},
            {{ adapter.quote("created_at") }},
            {{ adapter.quote("updated_at") }},
            {{ adapter.quote("campaign_id") }},
            {{ adapter.quote("description") }},
            {{ adapter.quote("position_id") }},
            {{ adapter.quote("top_issue_id") }}

        from source
    )
select *
from renamed
