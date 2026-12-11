-- properties_win_number must be populated on the HubSpot companies archive.
--
-- The archive model is a select * over the December copy, so it carries whatever
-- columns that copy happens to have, and it rebuilds properties_win_number from the
-- properties JSON. That matters on both shapes of copy: one taken after the HubSpot
-- companies stream stopped narrowing the property has no column at all, and one taken
-- before it has the column but leaves it NULL on every version written since. A dbt
-- snapshot only ever added columns, so the copy carries the second shape: the column
-- exists and is mostly empty (442,280 of 1,347,916 versions) while the JSON carries
-- 1,040,722. Asserting on the archive model rather than on the copy's column list is
-- what makes a lost column visible.
--
-- The reference is the companies archive's own population of the same property,
-- so this fails on a lost column rather than on a legitimately sparse property.
-- The archive holds every version, so the reference reads the open ones only and
-- the grain stays one row per company. Half is a wide margin: a lost column
-- reads zero against tens of thousands.
with
    archive as (

        select count(properties_win_number) as populated
        from {{ ref("int__hubspot_companies_archive_2025") }}

    ),

    raw_stream as (

        select count(get_json_object(properties, '$.win_number')) as populated
        from {{ source("archives", "snapshot__hubspot_api_companies_20261210") }}
        where dbt_valid_to is null

    )

select archive.populated as archive_populated, raw_stream.populated as raw_populated
from archive
cross join raw_stream
where archive.populated < raw_stream.populated * 0.5
