-- TEMPORARY. Aggregate-only proof of the contact-to-company cutover, dropped
-- before the PR is ready for review. The advisor brief's numbers are read from a
-- CI preview schema, where a person cannot read raw.hubspot directly. Counts
-- only, never a person-level value.
--
-- `before` recomputes the previous behaviour here rather than reading a saved
-- copy: staging is a view, so at build time only its new definition exists.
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
    frozen as (
        select cast(id as string) as id, companies
        from {{ source("airbyte_source", "hubspot_api_contacts") }}
        where companies is not null and trim(companies) not in ('', '[]')
    ),

    history as (
        select id, _source, companies, email, first_name, last_name, updated_at
        from {{ ref("int__hubspot_contacts_history") }}
    ),

    live_contacts as (
        select cast(hs_object_id as string) as id, hs_merged_object_ids
        from {{ source("lakeflow_source", "contacts") }}
        where hs_object_id is not null
    ),

    -- Survivors keeping their own id are not merges, so they are excluded here
    -- exactly as the staging model excludes them.
    merged_away_ids as (
        select distinct trim(exploded.merged_id) as id
        from live_contacts
        lateral view explode(split(hs_merged_object_ids, ';')) exploded as merged_id
        where
            nullif(trim(hs_merged_object_ids), '') is not null
            and trim(exploded.merged_id) <> ''
            and trim(exploded.merged_id) <> live_contacts.id
    ),

    self_listing_ids as (
        select id
        from live_contacts
        where
            nullif(trim(hs_merged_object_ids), '') is not null
            and array_contains(split(hs_merged_object_ids, ';'), id)
    ),

    live_ids as (select id from live_contacts),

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

    snapshot_status as (
        select
            published_snapshot.contact_id,
            published_snapshot.company_ids_json,
            live_ids.id is not null as is_live,
            merged_away_ids.id is not null as is_merged_away,
            self_listing_ids.id is not null as is_self_listing
        from published_snapshot
        left join live_ids on live_ids.id = published_snapshot.contact_id
        left join merged_away_ids on merged_away_ids.id = published_snapshot.contact_id
        left join
            self_listing_ids on self_listing_ids.id = published_snapshot.contact_id
    ),

    -- A snapshot applies under exactly the staging model's rule.
    applicable as (
        select contact_id, company_ids_json
        from snapshot_status
        where is_live and not is_merged_away
    ),

    -- The previous behaviour: Lakeflow's primary union the frozen array.
    before as (
        select
            history.id,
            history._source,
            history.email,
            history.first_name,
            history.last_name,
            history.updated_at,
            case
                when history._source = 'lakeflow' and frozen.id is not null
                then
                    array_distinct(
                        concat(
                            coalesce(
                                from_json(history.companies, 'array<string>'), array()
                            ),
                            from_json(frozen.companies, 'array<string>')
                        )
                    )
                when nullif(trim(history.companies), '') is null
                then cast(null as array<string>)
                else from_json(history.companies, 'array<string>')
            end as company_ids
        from history
        left join frozen on frozen.id = history.id
    ),

    -- What the model emits, plus the same set recomputed with the snapshot held
    -- back, so a rewrite that is not the snapshot is visible.
    after as (
        select id, companies from {{ ref("stg_airbyte_source__hubspot_api_contacts") }}
    ),

    paired as (
        select
            before.id,
            before._source,
            before.email,
            before.first_name,
            before.last_name,
            before.updated_at,
            before.company_ids as before_company_ids,
            case
                when nullif(trim(after.companies), '') is null
                then cast(null as array<string>)
                else from_json(after.companies, 'array<string>')
            end as after_company_ids,
            applicable.contact_id is not null as snapshot_applied,
            applicable.company_ids_json
        from before
        inner join after on after.id = before.id
        left join applicable on applicable.contact_id = before.id
    ),

    -- The expected output, computed independently of the model.
    expected as (
        select
            paired.id,
            case
                when paired.snapshot_applied
                then
                    array_distinct(
                        concat(
                            coalesce(paired.before_company_ids, array()),
                            coalesce(
                                from_json(paired.company_ids_json, 'array<string>'),
                                array()
                            )
                        )
                    )
                else paired.before_company_ids
            end as company_ids
        from paired
    ),

    company_sets as (
        select
            paired.id,
            paired._source,
            array_sort(array_distinct(paired.before_company_ids)) as before_set,
            array_sort(array_distinct(paired.after_company_ids)) as after_set,
            array_sort(array_distinct(expected.company_ids)) as expected_set
        from paired
        inner join expected on expected.id = paired.id
    ),

    companies_source as (
        select
            id as company_id,
            lower(candidate_email) as company_email,
            lower(trim(candidate_name)) as company_name
        from {{ ref("stg_airbyte_source__hubspot_api_companies") }}
    ),

    contacts_source as (
        select
            id,
            lower(email) as contact_email,
            lower(trim(concat(first_name, ' ', last_name))) as contact_name,
            updated_at
        from {{ ref("int__hubspot_contacts") }}
    ),

    -- Both rankings, side by side, so one query yields the parity proof.
    winners as (
        select
            contact_id,
            max(case when side = 'before' then company_id end) as before_company_id,
            max(case when side = 'after' then company_id end) as after_company_id,
            max(
                case when side = 'after' and is_new_link then 1 else 0 end
            ) as after_link_is_new
        from
            (
                select
                    contact_id,
                    company_id,
                    side,
                    row_number() over (
                        partition by contact_id, side
                        order by
                            email_match desc, name_match desc, source_updated_at desc
                    ) as row_rank,
                    company_id is not null as is_new_link
                from
                    (
                        select
                            paired.id as contact_id,
                            exploded.company_id,
                            'before' as side,
                            case
                                when
                                    source.contact_email
                                    = companies_source.company_email
                                then 1
                                else 0
                            end as email_match,
                            case
                                when source.contact_name = companies_source.company_name
                                then 1
                                else 0
                            end as name_match,
                            source.updated_at as source_updated_at,
                            case
                                when
                                    not array_contains(
                                        coalesce(paired.before_company_ids, array()),
                                        exploded.company_id
                                    )
                                then true
                                else false
                            end as is_new_link
                        from paired
                        inner join contacts_source as source on source.id = paired.id
                        lateral view
                            explode(paired.before_company_ids) exploded as company_id
                        left join
                            companies_source
                            on companies_source.company_id = exploded.company_id

                        union all

                        select
                            paired.id as contact_id,
                            exploded.company_id,
                            'after' as side,
                            case
                                when
                                    source.contact_email
                                    = companies_source.company_email
                                then 1
                                else 0
                            end as email_match,
                            case
                                when source.contact_name = companies_source.company_name
                                then 1
                                else 0
                            end as name_match,
                            source.updated_at as source_updated_at,
                            case
                                when
                                    not array_contains(
                                        coalesce(paired.before_company_ids, array()),
                                        exploded.company_id
                                    )
                                then true
                                else false
                            end as is_new_link
                        from paired
                        inner join contacts_source as source on source.id = paired.id
                        lateral view
                            explode(paired.after_company_ids) exploded as company_id
                        left join
                            companies_source
                            on companies_source.company_id = exploded.company_id
                    ) as sided
            ) as ranked
        where row_rank = 1
        group by contact_id
    ),

    cas_source as (
        select id as company_id
        from {{ ref("stg_airbyte_source__hubspot_api_companies") }}
        where is_cas_supported
    ),

    -- A published snapshot that does not contain the contact's Lakeflow primary.
    -- A count that only grows across loads means the loader is not landing
    -- changed sets.
    primary_check as (
        select
            snapshot_status.contact_id,
            history.companies as history_companies,
            snapshot_status.company_ids_json
        from snapshot_status
        inner join history on history.id = snapshot_status.contact_id
        where
            snapshot_status.is_live
            and not snapshot_status.is_merged_away
            and nullif(trim(history.companies), '') is not null
    ),

    primary_absent as (
        select primary_check.contact_id
        from primary_check
        where
            not array_contains(
                coalesce(
                    from_json(primary_check.company_ids_json, 'array<string>'), array()
                ),
                regexp_replace(primary_check.history_companies, '[\\\\[\\\\]" ]', '')
            )
    ),

    excluded_merged_away as (
        select contact_id from snapshot_status where is_live and is_merged_away
    ),

    kept_self_listing as (
        select contact_id from snapshot_status where is_live and is_self_listing
    )

select
    'live_contacts_with_a_published_snapshot' as check_name,
    (select count(*) from paired where _source = 'lakeflow') as denominator,
    (
        select count(*) from snapshot_status where is_live and not is_merged_away
    ) as numerator
from (select 1)

union all

select
    'live_contacts_with_no_published_snapshot',
    (select count(*) from paired where _source = 'lakeflow'),
    (
        select count(*)
        from paired
        where
            _source = 'lakeflow'
            and not exists (
                select 1
                from snapshot_status
                where
                    snapshot_status.contact_id = paired.id
                    and snapshot_status.is_live
                    and not snapshot_status.is_merged_away
            )
    )
from (select 1)

union all

select
    'multi_company_contacts_before',
    (select count(*) from company_sets),
    (select count_if(size(coalesce(before_set, array())) > 1) from company_sets)
from (select 1)

union all

select
    'multi_company_contacts_after',
    (select count(*) from company_sets),
    (select count_if(size(coalesce(after_set, array())) > 1) from company_sets)
from (select 1)

union all

select
    'campaign_winner_changes_on_unchanged_company_set',
    (select count(*) from company_sets where before_set <=> after_set),
    (
        select count(*)
        from winners
        inner join company_sets on company_sets.id = winners.contact_id
        where
            company_sets.before_set <=> company_sets.after_set
            and not (winners.before_company_id <=> winners.after_company_id)
    )
from (select 1)

union all

select
    'source_precedence_violations',
    (select count(*) from company_sets),
    (select count(*) from company_sets where not (after_set <=> expected_set))
from (select 1)

union all

select
    'frozen_only_contacts_still_carrying_their_frozen_list',
    (select count(*) from company_sets where _source = 'airbyte'),
    (
        select count(*)
        from company_sets
        where _source = 'airbyte' and after_set <=> before_set
    )
from (select 1)

union all

select
    'cas_contacts_before',
    (select count(*) from company_sets),
    (
        select count(distinct paired.id)
        from paired
        lateral view explode(paired.before_company_ids) exploded as company_id
        inner join cas_source on cas_source.company_id = exploded.company_id
    )
from (select 1)

union all

select
    'cas_contacts_after',
    (select count(*) from company_sets),
    (
        select count(distinct paired.id)
        from paired
        lateral view explode(paired.after_company_ids) exploded as company_id
        inner join cas_source on cas_source.company_id = exploded.company_id
    )
from (select 1)

union all

select
    'live_contacts_whose_primary_is_missing_from_their_snapshot',
    (select count(*) from primary_check),
    (select count(*) from primary_absent)
from (select 1)

union all

select
    'contacts_whose_winner_changes',
    (select count(*) from winners where before_company_id is not null),
    (select count(*) from winners where not (before_company_id <=> after_company_id))
from (select 1)

union all

select
    'winner_changes_explained_by_a_new_snapshot_link',
    (select count(*) from winners where not (before_company_id <=> after_company_id)),
    (
        select count(*)
        from winners
        where not (before_company_id <=> after_company_id) and after_link_is_new = 1
    )
from (select 1)

union all

select
    'winner_changes_not_explained_by_a_new_link',
    (select count(*) from winners where not (before_company_id <=> after_company_id)),
    (
        select count(*)
        from winners
        where not (before_company_id <=> after_company_id) and after_link_is_new = 0
    )
from (select 1)

union all

select
    'contacts_excluded_as_merged_away',
    (select count(*) from snapshot_status where is_live),
    (select count(*) from excluded_merged_away)
from (select 1)

union all

select
    'self_listing_survivors_that_kept_their_snapshot',
    (select count(*) from snapshot_status where is_live),
    (select count(*) from kept_self_listing)
from (select 1)
