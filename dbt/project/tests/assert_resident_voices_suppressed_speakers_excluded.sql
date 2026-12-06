{{ config(severity="error") }}

-- The staging filter is a privacy promise, and an anti-join that matches nothing
-- still compiles and still builds, so a green build says nothing about it. This
-- reads the source the filter reads and fails on any comment whose speaker is in
-- the register but whose row survived into staging.
--
-- The split is spelled out rather than taken from the model, so an edit that broke
-- the model's own split cannot make the model and this test agree while both stop
-- matching. user_ids holds a semicolon-delimited list, so each element is compared
-- separately; the whole string never equals one identifier.
with
    suppressed_speakers as (
        select trim(identifier_value) as gp_api_user_id
        from {{ ref("stg_source_dsar__suppressed_identifiers") }}
        where identifier_type = 'gp_api_user_id'
    ),

    source_speakers as (
        select source.quote_id, trim(speaker.id) as gp_api_user_id
        from {{ source("resident_voices", "pro_district_resident_voices") }} as source
        lateral view explode(split(source.user_ids, ';')) speaker as id
    ),

    suppressed_comments as (
        select source_speakers.quote_id
        from source_speakers
        inner join
            suppressed_speakers as register
            on source_speakers.gp_api_user_id = register.gp_api_user_id
    )

select staged.quote_id
from {{ ref("stg_resident_voices__pro_district_resident_voices") }} as staged
inner join suppressed_comments using (quote_id)
