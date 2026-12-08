-- TEMPORARY. Aggregate-only proof of the contact-to-company cutover, dropped
-- before the PR is ready for review. It exists so the numbers in an advisor
-- brief can be read from a CI preview schema, where the reader has no access to
-- raw.hubspot. No person-level values leave it: counts only.
--
-- Materialized as a table, not the folder's default view, so the numbers can be
-- read after the build with the privileges the build had.
{{ config(materialized="table", tags=["temporary_audit"]) }}

with
    lakeflow_contacts as (
        select cast(hs_object_id as string) as id
        from {{ source("lakeflow_source", "contacts") }}
        where hs_object_id is not null
    ),

    merged as (
        select merged_contact_id
        from {{ ref("int__hubspot_contact_merges") }}
        where merged_contact_id is not null
    )

select
    'merged_away_still_in_lakeflow' as check_name,
    count(*) as merged_away_total,
    count_if(lakeflow_contacts.id is not null) as still_in_lakeflow
from merged
left join lakeflow_contacts on lakeflow_contacts.id = merged.merged_contact_id
