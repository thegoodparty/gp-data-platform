with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (
                `campaign_id`,
                `created_at`,
                `edit_count`,
                `finding_id`,
                `id`,
                `routed_outreach_id`,
                `routed_story_id`,
                `routed_website_id`,
                `updated_at`
            ),
            cast(`campaign_id` as bigint) as `campaign_id`,
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`edit_count` as bigint) as `edit_count`,
            cast(`finding_id` as bigint) as `finding_id`,
            cast(`id` as bigint) as `id`,
            cast(`routed_outreach_id` as bigint) as `routed_outreach_id`,
            cast(`routed_story_id` as bigint) as `routed_story_id`,
            cast(`routed_website_id` as bigint) as `routed_website_id`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
        from {{ source("gp_api", "race_opponent_contrast") }}
    ),
    renamed as (
        select
            id,
            status,
            routing,
            issue_tag,
            edit_count,
            finding_id,
            source_url,
            campaign_id,
            opponent_fact,
            candidate_fact,
            routed_story_id,
            contrast_sentence,
            routed_website_id,
            routed_outreach_id,
            cast(`created_at` as timestamp) as `created_at`,
            cast(`updated_at` as timestamp) as `updated_at`
        from source
    )
select *
from renamed
