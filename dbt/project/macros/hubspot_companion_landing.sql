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

{#- The message for a missing landing relation, naming which one is absent. -#}
{% macro companion_landing_missing_message(model_name, landing, runs) %}
    {%- set missing = [] -%}
    {%- for relation in [landing, runs] -%}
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
