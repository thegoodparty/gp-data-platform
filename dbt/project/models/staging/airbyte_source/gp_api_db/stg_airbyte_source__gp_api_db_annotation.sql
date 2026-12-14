with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (`author_user_id`, `created_at`, `end`, `start`, `updated_at`),
            cast(`author_user_id` as bigint) as `author_user_id`,
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`end` as bigint) as `end`,
            cast(`start` as bigint) as `start`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
        from {{ source("gp_api", "annotation") }}
    ),
    renamed as (
        select
            id,
            cast(`start` as int) as `start`,
            cast(`end` as int) as `end`,
            kind,
            note_id,
            json_path,
            cast(`created_at` as timestamp) as `created_at`,
            cast(`updated_at` as timestamp) as `updated_at`,
            resource_id,
            resource_type,
            cast(`author_user_id` as int) as `author_user_id`,
            annotation_review_id,
            chat_conversation_id,
            annotation_bug_report_id
        from source
    )
select *
from renamed
