{{ config(materialized="table") }}

-- A table, not the folder's view default: the mart then holds its own copy, so
-- gp-api's read depends on this schema's grant and not on access to the sandbox
-- table the research owner refreshes.
select *
from {{ ref("stg_resident_voices__pro_district_resident_voices") }}
