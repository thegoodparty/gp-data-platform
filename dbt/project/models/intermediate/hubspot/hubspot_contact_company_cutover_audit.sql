-- TEMPORARY. Aggregate-only proof of the contact-to-company cutover, dropped
-- before the PR is ready for review. It exists so the numbers an advisor brief
-- asks for can be read from a CI preview schema, where a person cannot read
-- raw.hubspot directly. Counts only, never a person-level value.
--
-- Materialized as a table, not the folder's default view, so the numbers can
-- still be read after the build with the privileges the build had.
{{ config(materialized="table", tags=["temporary_audit"]) }}

{% set landing = source(
    "hubspot_companion", "companion_contact_company_associations"
) %}
{% set runs = source(
    "hubspot_companion", "companion_contact_company_associations_runs"
) %}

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
    ),

    -- The brief's own formulation: the lakeflow rows in the never-delete history
    -- table whose id a survivor names, that the Lakeflow relation still returns.
    history_lakeflow as (
        select id, merged_object_ids
        from {{ ref("int__hubspot_contacts_history") }}
        where _source = 'lakeflow'
    ),

    history_named as (
        select distinct trim(exploded.id) as id
        from history_lakeflow
        lateral view
            explode(
                split(regexp_replace(merged_object_ids, '[\\\\[\\\\]" ]', ''), '[;,]')
            ) exploded as id
        where merged_object_ids is not null and trim(exploded.id) <> ''
    ),

    history_scored as (
        select history_named.id, lakeflow_contacts.id as live_id
        from history_named
        left join lakeflow_contacts on lakeflow_contacts.id = history_named.id
    ),

    -- The ids the loader would have read, because it reads Lakeflow's live set.
    merged_away_still_live as (select id from frozen_scored where live_id is not null),

    landing as (select contact_id, company_ids_json, run_id from {{ landing }}),

    published as (
        select landing.*
        from landing
        inner join {{ runs }} as runs on landing.run_id = runs.run_id
    )

select
    'frozen_merged_named_ids' as check_name,
    count(*) as denominator,
    count_if(live_id is not null) as numerator
from frozen_scored

union all

select 'history_lakeflow_named_ids', count(*), count_if(live_id is not null)
from history_scored

union all

select 'lakeflow_own_merge_named_ids', count(*), count_if(live_id is not null)
from lakeflow_scored

union all

select
    'landing_contacts_that_are_merged_away_and_still_live',
    count(distinct merged_away_still_live.id),
    count(distinct landing.contact_id)
from merged_away_still_live
left join landing on landing.contact_id = merged_away_still_live.id

union all

select
    'published_rows_that_are_merged_away_and_still_live',
    count(distinct merged_away_still_live.id),
    count(distinct published.contact_id)
from merged_away_still_live
left join published on published.contact_id = merged_away_still_live.id

union all

select
    'published_rows_with_links_that_are_merged_away_and_still_live',
    count(distinct merged_away_still_live.id),
    count(distinct published.contact_id)
from merged_away_still_live
left join
    published
    on published.contact_id = merged_away_still_live.id
    and published.company_ids_json is not null
    and trim(published.company_ids_json) not in ('', '[]')
