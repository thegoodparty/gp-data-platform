{{ config(enabled=var("techspeed_native_cutover_enabled", false)) }}

-- Fails when a landed native Sheet file has rows but loses an entire required
-- identity column. It catches wholesale column loss from a header/schema
-- mismatch; it does not catch missing files, shifted optional columns, wrong
-- tabs, or every header error.
with
    per_file as (
        select
            coalesce(
                cast(`_gdrive_metadata`.id as string),
                cast(`_file_metadata`.file_name as string),
                'unknown'
            ) as file_key,
            cast(`_gdrive_metadata`.version as string) as file_version,
            count(*) as landed_rows,
            count_if(
                nullif(trim(cast(first_name as string)), '') is not null
            ) as first_name_rows,
            count_if(
                nullif(trim(cast(last_name as string)), '') is not null
            ) as last_name_rows,
            count_if(nullif(trim(cast(state as string)), '') is not null) as state_rows
        from {{ source("techspeed", "candidates") }}
        group by 1, 2
    )

select file_key, file_version, landed_rows, first_name_rows, last_name_rows, state_rows
from per_file
where landed_rows > 0 and (first_name_rows = 0 or last_name_rows = 0 or state_rows = 0)
