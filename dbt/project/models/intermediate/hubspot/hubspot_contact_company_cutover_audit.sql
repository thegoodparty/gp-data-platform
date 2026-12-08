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
        select lakeflow_contacts.id as survivor_id, trim(exploded.id) as absorbed_id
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

    -- The never-delete history table's lakeflow rows, the formulation the brief
    -- describes in prose.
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

    -- The union of both formulations, so each candidate is characterised once.
    candidates as (
        select
            coalesce(frozen_merged.id, history_named.id) as id,
            frozen_merged.id is not null as in_merge_relation,
            history_named.id is not null as in_history
        from frozen_merged
        full outer join history_named on history_named.id = frozen_merged.id
    ),

    landed as (
        select
            candidates.id,
            candidates.in_merge_relation,
            candidates.in_history,
            lakeflow_contacts.id as live_id,
            lakeflow_contacts.updated_at as absorbed_updated_at,
            lakeflow_pairs.survivor_id,
            survivor.updated_at as survivor_updated_at,
            survivor.id is not null as survivor_is_live,
            published.company_ids_json,
            published.run_id
        from candidates
        left join lakeflow_contacts on lakeflow_contacts.id = candidates.id
        left join lakeflow_pairs on lakeflow_pairs.absorbed_id = candidates.id
        left join
            lakeflow_contacts as survivor on survivor.id = lakeflow_pairs.survivor_id
        left join
            (
                select
                    landing_table.contact_id,
                    landing_table.company_ids_json,
                    landing_table.run_id
                from {{ landing }} as landing_table
                inner join {{ runs }} as runs on landing_table.run_id = runs.run_id
            ) as published
            on published.contact_id = candidates.id
    ),

    still_live as (select * from landed where live_id is not null)

select
    'candidates_total' as check_name,
    cast(count(*) as bigint) as denominator,
    cast(count_if(live_id is not null) as bigint) as numerator,
    cast(null as double) as hours_since_absorbed_update
from landed

union all

select
    'candidates_in_merge_relation',
    count_if(in_merge_relation),
    count_if(in_merge_relation and live_id is not null),
    null
from landed

union all

select
    'candidates_in_history_lakeflow',
    count_if(in_history),
    count_if(in_history and live_id is not null),
    null
from landed

union all

select
    'still_live_with_a_live_naming_survivor',
    count(*),
    count_if(survivor_is_live),
    max(datediff(second, absorbed_updated_at, current_timestamp()) / 3600.0)
from still_live

union all

select
    'still_live_with_a_published_snapshot', count(*), count_if(run_id is not null), null
from still_live

union all

select
    'still_live_with_a_published_snapshot_that_has_links',
    count_if(run_id is not null),
    count_if(company_ids_json is not null and trim(company_ids_json) not in ('', '[]')),
    null
from still_live
