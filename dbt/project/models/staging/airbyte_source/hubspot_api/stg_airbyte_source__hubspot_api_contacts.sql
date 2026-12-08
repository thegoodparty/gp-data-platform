-- depends_on: {{ ref("hubspot_contact_property_columns") }}
-- Plain projection of the never-delete history layer over a frozen Airbyte feed
-- plus Lakeflow; the registry loop that types the properties runs there.
--
-- A contact's companies come from up to three sources:
-- history.companies  Lakeflow's primary company, one id or none.
-- snapshot           the companion loader's complete list, the only source that
-- can carry more than one link or reflect a link changed
-- since the freeze.
-- frozen array       the 2026-11-17 associations, kept so a company unlinked
-- since then still shows.
--
-- There is no coalesce between the branches. A contact created between a loader
-- run and this build has no snapshot yet, and a coalesce would hand it the frozen
-- array's absence in place of its Lakeflow primary.
--
-- A snapshot applies only to a live contact: present in Lakeflow's current
-- contacts table, and named by no other current row as merged into itself. The
-- history layer is never-delete, so a merged-away contact's last snapshot would
-- otherwise apply forever. A contact failing either test keeps the frozen union,
-- which is what it has today.
--
-- A feed with no completed run, or one whose link share collapsed, applies no
-- snapshot at all and warns. Roughly seventeen models read this view, including the
-- reverse-ETL send, and the loader DAG promises a contacts failure delays no build,
-- so this degrades to the pre-loader behaviour instead of failing the lineage.
{%- set landing = source(
    "hubspot_companion", "companion_contact_company_associations"
) -%}
{%- set runs = source(
    "hubspot_companion", "companion_contact_company_associations_runs"
) -%}
{%- set landed = (
    execute
    and adapter.get_relation(
        landing.database, landing.schema, landing.identifier
    )
    is not none
    and adapter.get_relation(runs.database, runs.schema, runs.identifier)
    is not none
) -%}
{%- if not landed and execute -%}
    {%- if companion_landing_must_exist() -%}
        {{
            exceptions.raise_compiler_error(
                companion_landing_missing_message(this.name, landing, runs)
            )
        }}
    {%- else -%}
        {{
            log(
                this.name
                ~ " reads the frozen company arrays alone: the landing tables are absent",
                info=True,
            )
        }}
    {%- endif -%}
{%- endif -%}
{%- set snapshot_applies = (
    landed
    and companion_contact_company_links_snapshot_usable(this.name, runs)
) -%}

{% if snapshot_applies %}
    with
        history as (select * from {{ ref("int__hubspot_contacts_history") }}),

        -- Frozen extras: the 2026-11-17 associations, kept until the associations
        -- loader replaces them, so a company unlinked since then still shows. Kept
        -- here rather than in the history table, which stays Lakeflow-pure.
        frozen_associations as (
            select cast(id as string) as id, companies
            from {{ source("airbyte_source", "hubspot_api_contacts") }}
            where companies is not null and trim(companies) not in ('', '[]')
        ),

        live_contacts as (
            select cast(hs_object_id as string) as id, hs_merged_object_ids
            from {{ source("lakeflow_source", "contacts") }}
            where hs_object_id is not null
        ),

        -- Every id some current contact names as merged into itself. A row that
        -- lists its own id is a survivor keeping it rather than a merge, so that
        -- case is excluded; keeping it would make survivors exclude themselves.
        merged_away_ids as (
            select distinct trim(exploded.merged_id) as id
            from live_contacts
            lateral view explode(split(hs_merged_object_ids, ';')) exploded as merged_id
            where
                nullif(trim(hs_merged_object_ids), '') is not null
                and trim(exploded.merged_id) <> ''
                and trim(exploded.merged_id) <> live_contacts.id
        ),

        -- The newest snapshot per contact among attempts that completed. An
        -- explicit `[]` is a real snapshot: it says the contact links no company,
        -- which no other source can say. An unmarked attempt never counts, so a
        -- read that died partway leaves the previous snapshots in force.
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

        -- Suppression is decided per contact id across every completed run, so an
        -- identifier a later snapshot drops cannot revive a suppressed link.
        suppressed_snapshot as (
            select distinct landing_table.contact_id
            from {{ landing }} as landing_table
            inner join
                {{ runs }} as runs_marker on landing_table.run_id = runs_marker.run_id
            where
                not
                {{ dsar_not_suppressed("landing_table.contact_id", "hs_contact_id") }}
        ),

        applicable_snapshot as (
            select
                published_snapshot.contact_id,
                from_json(
                    published_snapshot.company_ids_json, 'array<string>'
                ) as company_ids
            from published_snapshot
            inner join live_contacts on live_contacts.id = published_snapshot.contact_id
            where
                published_snapshot.contact_id
                not in (select id from merged_away_ids where id is not null)
                and published_snapshot.contact_id
                not in (select contact_id from suppressed_snapshot)
        )

    select
        history.id,
        case
            when applicable_snapshot.contact_id is not null
            then
                to_json(
                    array_distinct(
                        concat(
                            coalesce(
                                from_json(history.companies, 'array<string>'), array()
                            ),
                            applicable_snapshot.company_ids,
                            coalesce(
                                from_json(
                                    frozen_associations.companies, 'array<string>'
                                ),
                                array()
                            )
                        )
                    )
                )
            when history._source = 'lakeflow' and frozen_associations.id is not null
            then
                to_json(
                    array_distinct(
                        concat(
                            coalesce(
                                from_json(history.companies, 'array<string>'), array()
                            ),
                            from_json(frozen_associations.companies, 'array<string>')
                        )
                    )
                )
            else history.companies
        end as companies,
        history.created_at,
        history.updated_at
        {%- for prop in hubspot_generated_contact_properties() %}
            , {{ prop.column_name }}
        {%- endfor %}
    from history
    left join frozen_associations on history.id = frozen_associations.id
    left join applicable_snapshot on history.id = applicable_snapshot.contact_id
    -- On the resolved row, not the raw JSON: a Lakeflow row has no `properties`, and
    -- dsar_not_suppressed lets a NULL identifier pass. All three are qualified because
    -- the bridge joins a second relation, so a bare id would be ambiguous.
    where
        {{
            dsar_first_party_not_suppressed(
                "history.id",
                "hs_contact_id",
                "history.email",
                "history.phone",
            )
        }}

{% else %}
    with
        history as (select * from {{ ref("int__hubspot_contacts_history") }}),

        frozen_associations as (
            select cast(id as string) as id, companies
            from {{ source("airbyte_source", "hubspot_api_contacts") }}
            where companies is not null and trim(companies) not in ('', '[]')
        )

    select
        history.id,
        case
            when history._source = 'lakeflow' and frozen_associations.id is not null
            then
                to_json(
                    array_distinct(
                        concat(
                            coalesce(
                                from_json(history.companies, 'array<string>'), array()
                            ),
                            from_json(frozen_associations.companies, 'array<string>')
                        )
                    )
                )
            else history.companies
        end as companies,
        history.created_at,
        history.updated_at
        {%- for prop in hubspot_generated_contact_properties() %}
            , {{ prop.column_name }}
        {%- endfor %}
    from history
    left join frozen_associations on history.id = frozen_associations.id
    where
        {{
            dsar_first_party_not_suppressed(
                "history.id",
                "hs_contact_id",
                "history.email",
                "history.phone",
            )
        }}
{% endif %}
