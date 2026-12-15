with
    source as (
        select
            * except (`created_at`, `ocr_completed_at`),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`ocr_completed_at` as timestamp_ntz) as `ocr_completed_at`
        from {{ source("gp_api", "annotation_note_attachment") }}
    ),
    renamed as (
        select
            id,
            note_id,
            ocr_text,
            file_name,
            mime_type,
            ocr_error,
            ocr_status,
            storage_key,
            cast(`size_bytes` as int) as `size_bytes`,
            cast(`created_at` as timestamp) as `created_at`,
            cast(`ocr_completed_at` as timestamp) as `ocr_completed_at`
        from source
    )
select *
from renamed
