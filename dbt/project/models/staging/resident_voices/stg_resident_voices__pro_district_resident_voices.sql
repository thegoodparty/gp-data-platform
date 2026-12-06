{{ config(materialized="ephemeral") }}

-- The ten columns product reads, and nothing else. The projection is explicit
-- because a hand-built source can gain a column without notice.
--
-- Ephemeral: `quote` is free text and `user_ids` is read to filter on, so a
-- materialized view would expose the sandbox table's text to every holder of
-- SELECT on the staging schema. As a CTE it exists only inside the mart.
select
    district_id,
    quote_id,
    quote,
    is_synthetic,
    source,
    tier,
    display_rank,
    location_status,
    lat_fuzzed,
    lon_fuzzed
from {{ source("resident_voices", "pro_district_resident_voices") }}
-- user_ids is read and never selected: a person who asked for deletion should
-- not still have their comment served. It holds a semicolon-delimited list, so
-- each element is compared separately; the whole string never equals one id.
where
    not exists (
        select 1
        from {{ ref("stg_source_dsar__suppressed_identifiers") }} as register
        where
            register.identifier_type = 'gp_api_user_id'
            and trim(register.identifier_value)
            in (select trim(id) from unnest(split(user_ids, ';')) as ids(id))
    )
