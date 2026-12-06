{{ config(severity="error") }}

-- The mart is a table replaced on every build, so a build that reads nothing
-- overwrites a populated mart with an empty one and every column test still passes
-- on zero rows. gp-api falls back to no map on an empty read, so the welcome breaks
-- without an error anywhere. That is the failure this table was published to end.
--
-- Compared against the source, never a literal count, because the research owner
-- rebuilds that table by hand. The expectation counts the source rows the staging
-- filter should keep, so a source where every comment is correctly suppressed
-- expects zero and passes; only rows that should have survived and did not fail.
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

    suppressed_quotes as (
        select distinct source_speakers.quote_id as suppressed_quote_id
        from source_speakers
        inner join
            suppressed_speakers as register
            on source_speakers.gp_api_user_id = register.gp_api_user_id
    ),

    expected as (
        select count(*) as expected_rows
        from {{ source("resident_voices", "pro_district_resident_voices") }} as source
        left anti join
            suppressed_quotes on source.quote_id = suppressed_quotes.suppressed_quote_id
    ),

    staged as (
        select count(*) as staged_rows
        from {{ ref("stg_resident_voices__pro_district_resident_voices") }}
    )

select expected.expected_rows, staged.staged_rows
from expected, staged
where expected.expected_rows > 0 and staged.staged_rows = 0
