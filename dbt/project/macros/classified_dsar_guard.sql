{#-
    A classified view that runs the DSAR anti-join passes everyone: the register
    is unclassified, a view's policies evaluate as the reader, so `analyst` reads
    the register empty and "not suppressed" is true for every row. A table runs
    the check once, at build time, as the build principal, which is exempt and
    does read it. So a classified model must not be a view that carries the
    check, whether its own code reads the register or a view or ephemeral parent
    does.

    A hook, not a singular test: a test with no model dependency is not selected
    by CI's `state:modified+`, so it would not run on the PR that causes this. The
    call site in dbt_project.yml gates it to the PR schema, so a guard bug can
    never fail the prod nightly.
-#}
{% macro guard_is_classified(node) %}
    {{
        return(
            node.resource_type == "seed"
            or (node.config.get("databricks_tags") or {}).get("classified") == "true"
        )
    }}
{% endmacro %}

{#- Every relation upstream, which is how far `classified` propagates. -#}
{% macro guard_inherits_classified(node) %}
    {%- if guard_is_classified(node) -%} {{ return(true) }} {%- endif -%}
    {%- for dep in node.depends_on.nodes if dep in graph.nodes -%}
        {%- if guard_inherits_classified(graph.nodes[dep]) -%}
            {{ return(true) }}
        {%- endif -%}
    {%- endfor -%}
    {{ return(false) }}
{% endmacro %}

{#- The check runs at query time if this model reads the register, or a view or
    ephemeral parent does: the SQL a reader's query actually executes. -#}
{% macro guard_reads_register_at_query_time(node) %}
    {%- if "model.goodparty_data_catalog.stg_source_dsar__suppressed_identifiers" in node.depends_on.nodes -%}
        {{ return(true) }}
    {%- endif -%}
    {%- for dep in node.depends_on.nodes if dep in graph.nodes -%}
        {%- set parent = graph.nodes[dep] -%}
        {%- if parent.config.materialized in (
            "view",
            "ephemeral",
        ) and guard_reads_register_at_query_time(parent) -%}
            {{ return(true) }}
        {%- endif -%}
    {%- endfor -%}
    {{ return(false) }}
{% endmacro %}

{% macro assert_classified_views_run_dsar_at_build_time() %}
    {%- if not execute -%} {{ return("") }} {%- endif -%}
    {%- set found = [] -%}
    {%- for node in graph.nodes.values() if node.resource_type == "model" and node.config.materialized == "view" -%}
        {%- if guard_inherits_classified(
            node
        ) and guard_reads_register_at_query_time(node) -%}
            {%- do found.append(node.name ~ " (" ~ node.original_file_path ~ ")") -%}
        {%- endif -%}
    {%- endfor -%}
    {%- if found -%}
        {{
            exceptions.raise_compiler_error(
                "A classified view must not run the DSAR anti-join at query time: analyst"
                ~ " reads the register empty, so the check passes every row and suppressed"
                ~ " people reappear. Materialize it as a table, which runs the check once as"
                ~ " the build principal.\n  "
                ~ found
                | join("\n  ")
            )
        }}
    {%- endif -%}
    {{ return("") }}
{% endmacro %}
