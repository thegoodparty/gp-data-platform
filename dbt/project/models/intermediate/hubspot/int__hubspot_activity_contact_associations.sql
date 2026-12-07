-- The newest companion snapshot of each activity's linked contact ids, one row
-- per activity, shared by the two staging models that need it: `contact_ids` on
-- the engagements model, `contacts` on the calls one.
--
-- A table because both models read it and the landing is append-only, so the
-- newest-row ranking over a table that gains rows every run is done once here
-- rather than once per reader.
--
-- The rank order is the analysis's (loaded_at, then extracted_at). No completion
-- marker exists for this landing and none is needed: the loader raises on any
-- error except no-associations, so a failed batch lands nothing, and a partial
-- run leaves unread activities at their previous snapshot, which is still true
-- as of that read.
--
-- `contact_ids_json` is passed through as landed, because the two frozen feeds
-- disagree on its form and each staging model rebuilds its own. An activity with
-- no companion row has no output row here, so the left join in staging leaves it
-- null exactly as it was before.
--
-- A missing landing table fails the build in prod and CI; only a dev run that
-- overrides the landing var gets the typed empty set.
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
