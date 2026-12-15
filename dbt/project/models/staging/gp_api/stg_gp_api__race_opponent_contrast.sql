with
    source as (
        select
            * except (`created_at`, `updated_at`),
            cast(`created_at` as timestamp_ntz) as `created_at`,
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
