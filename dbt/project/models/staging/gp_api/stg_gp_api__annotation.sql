with
    source as (select * from {{ source("gp_api", "annotation") }}),
    renamed as (
        select
            id,
            `start`,
            `end`,
            kind,
            note_id,
            json_path,
            cast(`created_at` as timestamp) as `created_at`,
            cast(`updated_at` as timestamp) as `updated_at`,
            resource_id,
            resource_type,
            `author_user_id`,
            annotation_review_id,
            chat_conversation_id,
            annotation_bug_report_id
        from source
    )
select *
from renamed
