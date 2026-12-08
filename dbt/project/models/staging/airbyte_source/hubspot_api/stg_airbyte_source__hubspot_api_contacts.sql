-- depends_on: {{ ref("hubspot_contact_property_columns") }}
-- depends_on: {{ ref("int__hubspot_contact_company_snapshot") }}
-- Plain projection of the never-delete history layer over a frozen Airbyte feed
-- plus Lakeflow; the registry loop that types the properties runs there.
--
-- A contact's companies are history.companies (the Lakeflow primary), the companion
-- loader's snapshot and the frozen 2026-11-17 array, which is kept so an unlinked
-- company still shows.
--
-- No coalesce between the branches: a contact created between a loader run and this
-- build has no snapshot, and a coalesce would drop its Lakeflow primary.
--
-- A snapshot applies only to a contact present in Lakeflow and named by no other
-- current row as merged into itself, since history is never-delete.
--
-- No completed run, or a collapsed link share, applies no snapshot and warns: about
-- seventeen models read this view and a contacts failure must delay no build.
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

        -- Frozen extras: the 2026-11-17 array, so a company unlinked since still
        -- shows. Kept here because the history table stays Lakeflow-pure.
        frozen_associations as (
            select cast(id as string) as id, companies
            from {{ source("airbyte_source", "hubspot_api_contacts") }}
            where companies is not null and trim(companies) not in ('', '[]')
        ),

        applicable_snapshot as (
            select contact_id, company_ids
            from {{ ref("int__hubspot_contact_company_snapshot") }}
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
    -- On the resolved row: a Lakeflow row has no `properties`, and a NULL identifier
    -- passes dsar_not_suppressed. Qualified because the bridge joins a second relation.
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
