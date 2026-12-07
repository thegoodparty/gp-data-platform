{#-
    Whether a missing landing table fails the build.

    The `hubspot_companion_landing_schema` default is `raw.hubspot`, where prod lands and CI
    reads, so a missing table there is an outage. A dev run overrides the var, so it keeps the
    empty set.
-#}
{% macro companion_landing_must_exist() %}
    {{
        return(
            var("hubspot_companion_landing_schema", "raw.hubspot") == "raw.hubspot"
        )
    }}
{% endmacro %}

{#-
    A companion activity's contact ids rebuilt in the bare-number form the frozen
    engagements feed uses, for the staging models that publish that column.

    The loader writes JSON of string ids (`["1","2"]`) while the engagements feed
    stores bare numbers (`[1,2]`). Both parse identically under
    `from_json(x, 'array<string>')`, which is how every reader reads them, but the
    column historically held bare numbers and keeping that shape byte for byte is
    cheaper than explaining a change. An empty set rebuilds as `[]`, and a null
    stays null so an activity with no companion row lands exactly as before.
-#}
{% macro companion_contact_ids_bare(column) %}
    concat('[', array_join(from_json({{ column }}, 'array<string>'), ','), ']')
{% endmacro %}

{#-
    The same rebuild in the quoted form the frozen calls feed uses. That feed
    stores `["1","2"]` and always has, so its readers get what they already had.
-#}
{% macro companion_contact_ids_quoted(column) %}
    to_json(from_json({{ column }}, 'array<string>'))
{% endmacro %}

{#-
    The message for a missing landing relation, naming which one is absent. `runs`
    is optional because the activity associations land one complete snapshot per
    activity and pair with no runs marker; passing the landing twice for those
    would print the same relation twice, so they omit it.
-#}
{% macro companion_landing_missing_message(model_name, landing, runs=none) %}
    {%- set missing = [] -%}
    {%- for relation in [landing, runs] if relation is not none -%}
        {%- if adapter.get_relation(
            relation.database, relation.schema, relation.identifier
        ) is none -%}
            {%- do missing.append(
                relation.database
                ~ "."
                ~ relation.schema
                ~ "."
                ~ relation.identifier
            ) -%}
        {%- endif -%}
    {%- endfor -%}
    {{
        return(
            model_name
            ~ ": a companion landing table is missing from the default landing schema: "
            ~ (missing | join(", "))
            ~ ". The loader writes it; a missing table means the loader has not run or cannot see the schema."
        )
    }}
{% endmacro %}
