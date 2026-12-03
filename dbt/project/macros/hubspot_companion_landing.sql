{#-
    Whether a missing landing table should fail the build rather than emit an empty set.

    The `hubspot_companion_landing_schema` default is `raw.hubspot`, which is where production
    lands and where CI reads. A dev run overrides the var, so it is the run that may legitimately
    point at a schema the loader never filled. Missing tables there are a dev setup gap, not an
    outage, so dev keeps the empty set.

    A var read at parse time, so this is stable across `dbt parse` and a compiled build.
-#}
{% macro companion_landing_must_exist() %}
    {{
        return(
            var("hubspot_companion_landing_schema", "raw.hubspot") == "raw.hubspot"
        )
    }}
{% endmacro %}

{#- The message for a missing landing relation, naming which one is absent. -#}
{% macro shipped_landing_missing(model_name, landing, runs) %}
    {%- set found = [] -%}
    {%- for relation in [landing, runs] -%}
        {%- if adapter.get_relation(
            relation.database, relation.schema, relation.identifier
        ) is none -%}
            {%- do found.append(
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
            ~ ": the companion landing table is missing in prod: "
            ~ (found | join(", "))
            ~ ". The loader writes it; a missing table means the loader has not run or cannot see the schema."
        )
    }}
{% endmacro %}
