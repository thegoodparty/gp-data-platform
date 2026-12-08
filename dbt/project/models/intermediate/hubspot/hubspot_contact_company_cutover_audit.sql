-- TEMPORARY. Aggregate-only proof of the contact-to-company cutover, dropped
-- before the PR is ready for review. It exists so the numbers in an advisor
-- brief can be read from a CI preview schema, where a person cannot read
-- raw.hubspot directly. Counts only, never a person-level value.
--
-- Materialized as a table, not the folder's default view, so the numbers can
-- still be read after the build with the privileges the build had.
{{ config(materialized="table", tags=["temporary_audit"]) }}

with
    lakeflow_contacts as (
        select cast(hs_object_id as string) as id, hs_merged_object_ids
        from {{ source("lakeflow_source", "contacts") }}
        where hs_object_id is not null
    ),

    -- Every id a current Lakeflow survivor names as merged into itself: the live
    -- signal, current as of the last sync, unlike the frozen feed's list.
    lakeflow_merged_ids as (
        select distinct trim(exploded.id) as id
        from lakeflow_contacts
        lateral view explode(split(hs_merged_object_ids, ';')) exploded as id
        where
            nullif(trim(hs_merged_object_ids), '') is not null
            and trim(exploded.id) <> ''
            and trim(exploded.id) <> lakeflow_contacts.id
    ),

    -- The merge list the dbt models read, built from the frozen feed.
    frozen_merged as (
        select merged_contact_id as id, surviving_contact_id
        from {{ ref("int__hubspot_contact_merges") }}
        where merged_contact_id is not null
    ),

    frozen_scored as (
        select
            frozen_merged.id,
            frozen_merged.surviving_contact_id,
            lakeflow_contacts.id as live_id,
            lakeflow_merged_ids.id as named_by_lakeflow
        from frozen_merged
        left join lakeflow_contacts on lakeflow_contacts.id = frozen_merged.id
        left join lakeflow_merged_ids on lakeflow_merged_ids.id = frozen_merged.id
    ),

    lakeflow_scored as (
        select lakeflow_merged_ids.id, lakeflow_contacts.id as live_id
        from lakeflow_merged_ids
        left join lakeflow_contacts on lakeflow_contacts.id = lakeflow_merged_ids.id
    )

select
    'frozen_merged_named_ids' as check_name,
    count(*) as total,
    count_if(live_id is not null) as still_live
from frozen_scored

union all

select
    'frozen_merged_still_live_named_by_lakeflow',
    count(*) filter (where live_id is not null),
    count(*) filter (where live_id is not null and named_by_lakeflow is not null)
from frozen_scored

union all

select
    'frozen_merged_still_live_with_no_frozen_survivor',
    count(*) filter (where live_id is not null),
    count(*) filter (where live_id is not null and surviving_contact_id is null)
from frozen_scored

union all

select 'lakeflow_own_merge_named_ids', count(*), count_if(live_id is not null)
from lakeflow_scored
