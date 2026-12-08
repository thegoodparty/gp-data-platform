-- TEMPORARY. Aggregate-only proof of the contact-to-company cutover, dropped
-- before the PR is ready for review. The advisor brief's numbers are read from a
-- CI preview schema, where a person cannot read raw.hubspot directly. Counts
-- only, never a person-level value.
--
-- `before` recomputes the previous behaviour here rather than reading a saved
-- copy: staging is a view, so at build time only its new definition exists.
--
-- One row of numbers, computed in a single pass. The earlier shape unioned one
-- query per metric, and repeating the heavy CTEs sixteen times drove the Spark
-- optimizer into an internal error.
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
        select
            landing_table.contact_id,
            landing_table.company_ids_json,
            from_json(landing_table.company_ids_json, 'array<string>') as company_ids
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
            published_snapshot.company_ids,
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
        select contact_id, company_ids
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

    -- What the model emits, plus the same set the model's rule implies, computed
    -- here independently so a rewrite that is not the snapshot shows up.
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
            array_sort(array_distinct(before.company_ids)) as before_set,
            array_sort(
                array_distinct(
                    case
                        when nullif(trim(after.companies), '') is null
                        then cast(null as array<string>)
                        else from_json(after.companies, 'array<string>')
                    end
                )
            ) as after_set,
            array_sort(
                array_distinct(
                    case
                        when coalesce(applicable.contact_id is not null, false)
                        then
                            concat(
                                coalesce(before.company_ids, array()),
                                coalesce(applicable.company_ids, array())
                            )
                        else before.company_ids
                    end
                )
            ) as expected_set,
            coalesce(applicable.contact_id is not null, false) as snapshot_applied,
            applicable.company_ids as snapshot_company_ids,
            before.company_ids as raw_before_set
        from before
        inner join after on after.id = before.id
        left join applicable on applicable.contact_id = before.id
    ),

    -- One row per contact and company per side, which both the ranking and the
    -- CaS counts read. The explode is the last element of its FROM clause because
    -- Spark rejects a join after a lateral view.
    exploded_company as (
        select
            paired.id as contact_id,
            'before' as side,
            exploded.company_id,
            paired.raw_before_set
        from paired
        lateral view explode(paired.raw_before_set) exploded as company_id

        union all

        select
            paired.id as contact_id,
            'after' as side,
            exploded.company_id,
            paired.raw_before_set
        from paired
        lateral view explode(paired.after_set) exploded as company_id
    ),

    companies_source as (
        select
            id as company_id,
            lower(candidate_email) as company_email,
            lower(trim(candidate_name)) as company_name,
            is_cas_supported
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

    -- The ranking inputs, with the company's own fields resolved. A company that
    -- never synced stays in the link set, as it does in the ranked model.
    scored as (
        select
            exploded_company.contact_id,
            exploded_company.side,
            exploded_company.company_id,
            not array_contains(
                coalesce(exploded_company.raw_before_set, array()),
                exploded_company.company_id
            ) as is_new_link,
            companies_source.is_cas_supported,
            case
                when source.contact_email = companies_source.company_email then 1 else 0
            end as email_match,
            case
                when source.contact_name = companies_source.company_name then 1 else 0
            end as name_match,
            source.updated_at as source_updated_at
        from exploded_company
        inner join contacts_source as source on source.id = exploded_company.contact_id
        left join
            companies_source
            on companies_source.company_id = exploded_company.company_id
    ),

    ranked as (
        select
            contact_id,
            side,
            company_id,
            is_new_link,
            is_cas_supported,
            row_number() over (
                partition by contact_id, side
                order by email_match desc, name_match desc, source_updated_at desc
            ) as row_rank
        from scored
    ),

    -- How many companies share a contact's best score, per side. The model ranks
    -- on email_match then name_match then the contact's own updated_at, which is
    -- identical across its companies, so a contact whose companies all score the
    -- same has no determined winner and the choice is arbitrary. Comparing two
    -- arbitrary choices reads as a movement that did not happen.
    top_email_match as (
        select contact_id, side, max(email_match) as email_match
        from scored
        group by contact_id, side
    ),

    top_name_match as (
        select scored.contact_id, scored.side, max(scored.name_match) as name_match
        from scored
        inner join
            top_email_match
            on top_email_match.contact_id = scored.contact_id
            and top_email_match.side = scored.side
            and top_email_match.email_match = scored.email_match
        group by scored.contact_id, scored.side
    ),

    tied_winners as (
        select scored.contact_id, scored.side, count(*) as top_scorers
        from scored
        inner join
            top_name_match
            on top_name_match.contact_id = scored.contact_id
            and top_name_match.side = scored.side
            and top_name_match.name_match = scored.name_match
        inner join
            top_email_match
            on top_email_match.contact_id = scored.contact_id
            and top_email_match.side = scored.side
            and top_email_match.email_match = scored.email_match
        group by scored.contact_id, scored.side
    ),

    winners as (
        select
            ranked.contact_id,
            max(
                case when ranked.side = 'before' then ranked.company_id end
            ) as before_company_id,
            max(
                case when ranked.side = 'after' then ranked.company_id end
            ) as after_company_id,
            max(
                case when ranked.side = 'after' and ranked.is_new_link then 1 else 0 end
            ) as after_link_is_new,
            max(
                case when ranked.side = 'before' then tied_winners.top_scorers end
            ) as before_top_scorers,
            max(
                case when ranked.side = 'after' then tied_winners.top_scorers end
            ) as after_top_scorers
        from ranked
        left join
            tied_winners
            on tied_winners.contact_id = ranked.contact_id
            and tied_winners.side = ranked.side
        where ranked.row_rank = 1
        group by ranked.contact_id
    ),

    cas as (
        select
            contact_id,
            count(
                distinct case when side = 'before' then company_id end
            ) as before_links,
            count(distinct case when side = 'after' then company_id end) as after_links,
            max(
                case when side = 'before' and is_cas_supported then 1 else 0 end
            ) as before_cas,
            max(
                case when side = 'after' and is_cas_supported then 1 else 0 end
            ) as after_cas
        from scored
        group by contact_id
    )

select
    count(*) as live_contacts,
    count_if(
        snapshot_status.is_live and not snapshot_status.is_merged_away
    ) as live_contacts_with_a_published_snapshot,
    count_if(
        paired._source = 'lakeflow'
        and not (snapshot_status.is_live and not snapshot_status.is_merged_away)
    ) as live_contacts_with_no_published_snapshot,
    count_if(
        size(coalesce(paired.before_set, array())) > 1
    ) as multi_company_contacts_before,
    count_if(
        size(coalesce(paired.after_set, array())) > 1
    ) as multi_company_contacts_after,
    count_if(
        paired.before_set <=> paired.after_set
        and not coalesce(winners.before_company_id <=> winners.after_company_id, true)
        and coalesce(winners.before_top_scorers, 0) = 1
        and coalesce(winners.after_top_scorers, 0) = 1
    ) as campaign_winner_changes_on_unchanged_company_set,
    count_if(
        paired.before_set <=> paired.after_set
        and not coalesce(winners.before_company_id <=> winners.after_company_id, true)
        and (
            coalesce(winners.before_top_scorers, 0) > 1
            or coalesce(winners.after_top_scorers, 0) > 1
        )
    ) as campaign_winner_changes_on_unchanged_set_from_a_tie,
    count_if(
        not (paired.after_set <=> paired.expected_set)
    ) as source_precedence_violations,
    count_if(
        paired._source = 'airbyte' and paired.after_set <=> paired.before_set
    ) as frozen_only_contacts_still_carrying_their_frozen_list,
    count_if(paired._source = 'airbyte') as frozen_only_contacts,
    count_if(cas.before_cas = 1) as cas_contacts_before,
    count_if(cas.after_cas = 1) as cas_contacts_after,
    count_if(
        paired.snapshot_applied
        and paired.raw_before_set is not null
        and size(paired.raw_before_set) > 0
        and not array_contains(
            coalesce(paired.snapshot_company_ids, array()), paired.raw_before_set[0]
        )
    ) as live_contacts_whose_primary_is_missing_from_their_snapshot,
    count_if(paired.snapshot_applied) as live_contacts_with_a_snapshot_applied,
    count_if(
        not coalesce(winners.before_company_id <=> winners.after_company_id, true)
        and coalesce(winners.before_top_scorers, 0) = 1
        and coalesce(winners.after_top_scorers, 0) = 1
    ) as contacts_whose_winner_changes,
    count_if(
        not coalesce(winners.before_company_id <=> winners.after_company_id, true)
        and coalesce(winners.before_top_scorers, 0) = 1
        and coalesce(winners.after_top_scorers, 0) = 1
        and winners.after_link_is_new = 1
    ) as winner_changes_explained_by_a_new_snapshot_link,
    count_if(
        not coalesce(winners.before_company_id <=> winners.after_company_id, true)
        and coalesce(winners.before_top_scorers, 0) = 1
        and coalesce(winners.after_top_scorers, 0) = 1
        and winners.after_link_is_new = 0
    ) as winner_changes_not_explained_by_a_new_link,
    count_if(
        snapshot_status.is_live and snapshot_status.is_merged_away
    ) as contacts_excluded_as_merged_away,
    count_if(
        snapshot_status.is_live
        and snapshot_status.is_self_listing
        and not snapshot_status.is_merged_away
    ) as self_listing_survivors_that_kept_their_snapshot
from paired
left join snapshot_status on snapshot_status.contact_id = paired.id
left join winners on winners.contact_id = paired.id
left join cas on cas.contact_id = paired.id
