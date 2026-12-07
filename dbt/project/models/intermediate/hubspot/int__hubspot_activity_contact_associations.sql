-- Newest companion snapshot of each activity's contact ids, read by the engagements
-- and calls staging models. A table so the ranking over the append-only landing runs
-- once, not per reader.
--
-- No run marker: the loader raises on any error but no-associations, so a failed
-- batch lands nothing and a partial run leaves an activity at its last read.
-- contact_ids_json passes through as landed; each staging model rebuilds its frozen
-- form. A missing landing fails prod and CI; a dev override gets the empty set.
{%- set landing = source(
    "hubspot_companion", "companion_activity_contact_associations"
) -%}
{%- set landed = (
    execute
    and adapter.get_relation(
        landing.database, landing.schema, landing.identifier
    )
    is not none
) -%}
{%- if not landed and execute -%}
    {%- if companion_landing_must_exist() -%}
        {{
            exceptions.raise_compiler_error(
                companion_landing_missing_message(this.name, landing)
            )
        }}
    {%- else -%}
        {{
            log(
                this.name
                ~ " emits an empty activity association set: the landing table is absent",
                info=True,
            )
        }}
    {%- endif -%}
{%- endif -%}

{{ config(materialized="table") }}

{% if landed %}
    select activity_type, activity_id, contact_ids_json
    from {{ landing }}
    qualify
        row_number() over (
            partition by activity_type, activity_id
            order by loaded_at desc, extracted_at desc
        )
        = 1
{% else %}
    select
        cast(null as string) as activity_type,
        cast(null as string) as activity_id,
        cast(null as string) as contact_ids_json
    where false
{% endif %}
