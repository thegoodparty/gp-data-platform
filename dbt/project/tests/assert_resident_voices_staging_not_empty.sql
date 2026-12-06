{{ config(severity="error") }}

-- The mart is a table replaced on every build, so a build that reads nothing
-- overwrites a populated mart with an empty one and every column test still
-- passes on zero rows. gp-api falls back to no map on an empty read, so the
-- welcome would break without an error anywhere.
--
-- Compared against the source rather than a literal count: the research owner
-- rebuilds that table by hand, so its size is not a contract. If the source
-- returns no rows to this reader (a masked identity, or a rebuild in progress),
-- there is nothing to be unequal to and the check stays quiet. A source with
-- rows and an empty result is the failure.
with
    counts as (
        select
            (
                select count(*)
                from {{ source("resident_voices", "pro_district_resident_voices") }}
            ) as source_rows,
            (
                select count(*)
                from {{ ref("stg_resident_voices__pro_district_resident_voices") }}
            ) as staged_rows
    )

select source_rows, staged_rows
from counts
where source_rows > 0 and staged_rows = 0
