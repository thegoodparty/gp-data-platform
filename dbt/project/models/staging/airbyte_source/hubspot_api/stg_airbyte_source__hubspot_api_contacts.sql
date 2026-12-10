-- depends_on: {{ ref("hubspot_contact_property_columns") }}
{#- Register the dependency at parse time only. A ref() in a comment is rendered on
    every compile, which would inject the ephemeral CTE into the dev branch too and
    send it at landing tables that are absent there. -#}
{%- if not execute -%}
    {%- do ref("int__hubspot_contact_company_snapshot") -%}
{%- endif -%}
-- Plain projection of the never-delete history layer over Lakeflow; the registry
-- loop that types the properties runs there.
--
-- A contact's companies are history.companies (the Lakeflow primary), the companion
-- loader's snapshot and the archived pre-freeze array, which is kept so a company
-- unlinked since still shows.
--
-- A snapshot applies only to a contact present in Lakeflow and named by no other
-- current row as merged into itself, since history is never-delete.
--
-- A missing landing relation raises in prod and CI and logs in dev; otherwise the
-- snapshot is read. A short or empty snapshot only adds fewer links.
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
                ~ " reads the archived company arrays alone: the landing tables are absent",
                info=True,
            )
        }}
    {%- endif -%}
{%- endif -%}

with
    history as (select * from {{ ref("int__hubspot_contacts_history") }}),

    -- Archived extras: the 2026-11-17 array, so a company unlinked since still shows.
    -- Kept here because the history table stays Lakeflow-pure.
    frozen_associations as (
        select cast(id as string) as id, companies
        from {{ source("archives", "snapshot__hubspot_api_contacts_20261210") }}
        where
            dbt_valid_to is null
            and companies is not null
            and trim(companies) not in ('', '[]')
    ),
    {%- if landed %}
        applicable_snapshot as (
            select contact_id, company_ids
            from {{ ref("int__hubspot_contact_company_snapshot") }}
        ),
    {%- endif %}

    -- No coalesce: a contact created between a loader run and this build has no
    -- snapshot, and a coalesce would drop its Lakeflow primary.
    resolved as (
        select
            history.id,
            case
                {%- if landed %}
                    when applicable_snapshot.contact_id is not null
                    then
                        to_json(
                            array_distinct(
                                concat(
                                    coalesce(
                                        from_json(history.companies, 'array<string>'),
                                        array()
                                    ),
                                    applicable_snapshot.company_ids,
                                    coalesce(
                                        from_json(
                                            frozen_associations.companies,
                                            'array<string>'
                                        ),
                                        array()
                                    )
                                )
                            )
                        )
                {%- endif %}
                when history._source = 'lakeflow' and frozen_associations.id is not null
                then
                    to_json(
                        array_distinct(
                            concat(
                                coalesce(
                                    from_json(history.companies, 'array<string>'),
                                    array()
                                ),
                                from_json(
                                    frozen_associations.companies, 'array<string>'
                                )
                            )
                        )
                    )
                else history.companies
            end as companies,
            history.created_at,
            history.updated_at,
            history.email,
            history.phone
            {%- for prop in hubspot_generated_contact_properties() %}
                , {{ prop.column_name }}
            {%- endfor %}
        from history
        left join frozen_associations on history.id = frozen_associations.id
        {%- if landed %}
            left join applicable_snapshot on history.id = applicable_snapshot.contact_id
        {%- endif %}
    )

select *
from resolved
-- On the resolved row: a Lakeflow row has no `properties`, and a NULL identifier
-- passes dsar_not_suppressed.
where
    {{
        dsar_first_party_not_suppressed(
            "id",
            "hs_contact_id",
            "email",
            "phone",
        )
    }}
