-- TEMPORARY. Aggregate-only proof of the contact-to-company cutover, dropped
-- before the PR is ready for review. It exists so the numbers an advisor brief
-- asks for can be read from a CI preview schema, where a person cannot read
-- raw.hubspot directly. Counts and timestamps only, never a person-level value.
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
        select
            cast(hs_object_id as string) as id,
            cast(lastmodifieddate as timestamp) as updated_at,
            hs_merged_object_ids
        from {{ source("lakeflow_source", "contacts") }}
        where hs_object_id is not null
    ),

    -- Every (survivor, absorbed id) pair a current Lakeflow row names: the live
    -- signal, current as of the last sync, unlike the frozen feed's list.
    lakeflow_pairs as (
        select
            lakeflow_contacts.id as survivor_id,
            lakeflow_contacts.updated_at as survivor_updated_at,
            trim(exploded.id) as absorbed_id
        from lakeflow_contacts
        lateral view explode(split(hs_merged_object_ids, ';')) exploded as id
        where
            nullif(trim(hs_merged_object_ids), '') is not null
            and trim(exploded.id) <> ''
            and trim(exploded.id) <> lakeflow_contacts.id
    ),

    -- The brief's own formulation: the merge list the dbt models read.
    frozen_merged as (
        select merged_contact_id as id, surviving_contact_id
        from {{ ref("int__hubspot_contact_merges") }}
        where merged_contact_id is not null
    ),

    frozen_still_live as (
        select
            frozen_merged.id,
            frozen_merged.surviving_contact_id,
            lakeflow_contacts.updated_at as absorbed_updated_at
        from frozen_merged
        inner join lakeflow_contacts on lakeflow_contacts.id = frozen_merged.id
    ),

    -- How the still-live absorbed ids are named: by a survivor Lakeflow still
    -- returns, or only by one that has itself gone.
    naming as (
        select
            frozen_still_live.id,
            count(distinct lakeflow_pairs.survivor_id) as lakeflow_survivors,
            count(distinct lakeflow_contacts.id) as live_lakeflow_survivors,
            max(lakeflow_pairs.survivor_updated_at) as newest_survivor_updated_at,
            max(frozen_still_live.absorbed_updated_at) as absorbed_updated_at
        from frozen_still_live
        left join lakeflow_pairs on lakeflow_pairs.absorbed_id = frozen_still_live.id
        left join lakeflow_contacts on lakeflow_contacts.id = lakeflow_pairs.survivor_id
        group by frozen_still_live.id, frozen_still_live.absorbed_updated_at
    ),

    -- The never-delete history table's lakeflow rows, the formulation the brief
    -- describes in prose. It also names ids absorbed into contacts that have
    -- themselves gone, so it reads higher than the merge relation.
    history_named as (
        select distinct trim(exploded.id) as id
        from {{ ref("int__hubspot_contacts_history") }}
        lateral view
            explode(
                split(regexp_replace(merged_object_ids, '[\\\\[\\\\]" ]', ''), '[;,]')
            ) exploded as id
        where
            _source = 'lakeflow'
            and merged_object_ids is not null
            and trim(exploded.id) <> ''
    ),

    history_still_live as (
        select history_named.id
        from history_named
        inner join lakeflow_contacts on lakeflow_contacts.id = history_named.id
    ),

    landing as (select contact_id, company_ids_json, run_id from {{ landing }}),

    published as (
        select landing.*
        from landing
        inner join {{ runs }} as runs on landing.run_id = runs.run_id
    )

select
    'frozen_merged_named_ids' as check_name,
    cast(count(*) as bigint) as denominator,
    cast(count_if(absorbed_updated_at is not null) as bigint) as numerator,
    cast(null as double) as hours_since_newest_survivor_update
from frozen_still_live

union all

select
    'frozen_merged_still_live_survivors',
    count(*),
    sum(lakeflow_survivors),
    max(datediff(second, newest_survivor_updated_at, current_timestamp()) / 3600.0)
from naming
where lakeflow_survivors > 0

union all

select
    'frozen_merged_still_live_survivor_is_live',
    count(*),
    sum(live_lakeflow_survivors),
    max(datediff(second, newest_survivor_updated_at, current_timestamp()) / 3600.0)
from naming
where live_lakeflow_survivors > 0

union all

select
    'history_lakeflow_named_ids',
    count(*),
    (select count(*) from history_still_live),
    null
from history_named

union all

select
    'published_rows_for_still_live_merged_ids',
    count(distinct frozen_still_live.id),
    count(distinct published.contact_id),
    null
from frozen_still_live
left join published on published.contact_id = frozen_still_live.id

union all

select
    'published_row_links_for_still_live_merged_ids',
    count_if(
        published.company_ids_json is not null
        and trim(published.company_ids_json) not in ('', '[]')
    ),
    count(distinct frozen_still_live.id),
    null
from frozen_still_live
left join published on published.contact_id = frozen_still_live.id
