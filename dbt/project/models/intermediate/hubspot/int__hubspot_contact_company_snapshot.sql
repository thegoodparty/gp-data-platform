{{ config(materialized="ephemeral") }}

-- The companion loader's snapshot for each contact it may apply to: live, not
-- merged away, not suppressed, and the newest row from a marked run.
--
-- Ephemeral so a dev build without the landing tables never materialises it, and
-- so a dbt unit test can run this SQL over fixtures.
{% set landing = source(
    "hubspot_companion", "companion_contact_company_associations"
) %}
{% set runs = source(
    "hubspot_companion", "companion_contact_company_associations_runs"
) %}

with
    live_contacts as (
        select cast(hs_object_id as string) as id, hs_merged_object_ids
        from {{ source("lakeflow_source", "contacts") }}
        where hs_object_id is not null
    ),

    -- Ids some other current row names as merged into itself. A row listing its
    -- own id is a survivor keeping it, so that case is excluded.
    merged_away_ids as (
        select distinct trim(exploded.merged_id) as id
        from live_contacts
        lateral view explode(split(hs_merged_object_ids, ';')) exploded as merged_id
        where
            nullif(trim(hs_merged_object_ids), '') is not null
            and trim(exploded.merged_id) <> ''
            and trim(exploded.merged_id) <> live_contacts.id
    ),

    -- Newest snapshot per contact among marked attempts. An explicit `[]` is a
    -- real snapshot; an unmarked attempt never counts.
    published_snapshot as (
        select landing_table.contact_id, landing_table.company_ids_json
        from {{ landing }} as landing_table
        inner join
            {{ runs }} as runs_marker on landing_table.run_id = runs_marker.run_id
        qualify
            row_number() over (
                partition by landing_table.contact_id
                order by landing_table.loaded_at desc, landing_table.run_id desc
            )
            = 1
    ),

    -- Per contact id across every completed run, so a dropped identifier cannot
    -- revive a suppressed link.
    suppressed_snapshot as (
        select distinct landing_table.contact_id
        from {{ landing }} as landing_table
        inner join
            {{ runs }} as runs_marker on landing_table.run_id = runs_marker.run_id
        where not {{ dsar_not_suppressed("landing_table.contact_id", "hs_contact_id") }}
    )

select
    published_snapshot.contact_id,
    from_json(published_snapshot.company_ids_json, 'array<string>') as company_ids
from published_snapshot
inner join live_contacts on live_contacts.id = published_snapshot.contact_id
where
    published_snapshot.contact_id
    not in (select id from merged_away_ids where id is not null)
    and published_snapshot.contact_id
    not in (select contact_id from suppressed_snapshot)
