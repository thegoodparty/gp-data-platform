{#-
    Stamps `sensitive` on the raw-table columns the source YAML and the L2
    seed declare, so tag propagation has something to carry the masks down
    from. `dbt build` never alters a source relation, so the declarations would
    otherwise stay declarative forever.

    Also stamps `classified = true` on every raw table declared as a source,
    whether or not any of its columns are sensitive, and not on the L2 seed
    tables (those are not sources). The catalog row filter returns no rows from
    an unclassified table, so without it every masked reader sees raw as empty,
    and so does every prod view over a raw table. Undeclared tables stay
    unclassified on purpose: being named in the sources YAML is what says the
    table was reviewed.

    Prod only. `on-run-start` also fires for `dbt seed`, which is the prod job's
    first step, so the WHICH gate keeps the hook from running before the L2
    seed it reads exists. CI and dev targets never match, so they never touch a
    raw table.

    Reads the current tags once and writes only what differs, because steady
    state should be zero statements: `create or replace table` keeps a table's
    tags, so only a loader that drops and recreates leaves work behind.

    Never unsets. A declaration removed from the YAML leaves its tag in place:
    a stale tag over-masks, which fails safe, whereas guessing at provenance
    would let a tag that arrived by propagation be deleted.

    The seed is located through graph.nodes rather than ref(), because a ref()
    reached only from a hook leaves dbt unable to infer the operation's
    dependencies and parsing fails.

    Every candidate -- the source declarations, the L2 seed columns and the raw
    tables to classify -- is checked before the first ALTER, so a failure on any
    of them leaves nothing applied. A declared raw table the catalog does not
    hold yet fails the build with its name: the next prod run would otherwise
    die partway through the classification loop, after the column tags landed.

    The scope is two lists, both read by the check in `dbt/tests`: catalog and
    schema pairs, and whole catalogs whose every schema is a source. A
    declaration outside both is refused in CI rather than skipped here.
-#}
{% macro apply_source_sensitive_tags() %}

    {#- dbt renders an on-run-start hook once at parse time, where execute is
        false and the graph is an empty dict: no nodes, no sources. That render
        reaches the target gate below as a match, so without this guard the
        graph walk raises before any model runs and the whole build dies. CI's
        target hides it, since the gate returns early there. -#}
    {%- if not execute -%} {{ return("") }} {%- endif -%}

    {%- if target.name != "prod" or flags.WHICH not in ("run", "build") -%}
        {{ return("") }}
    {%- endif -%}

    {%- set source_pairs = declared_source_sensitive_tags() -%}
    {%- set l2_pairs = declared_l2_sensitive_tags() -%}
    {%- set expected = {} -%}
    {%- for pairs in [source_pairs, l2_pairs] -%}
        {%- for key, declared in pairs.items() -%}
            {%- do expected.update({key: declared}) -%}
        {%- endfor -%}
    {%- endfor -%}
    {%- set classified_candidates = declared_raw_source_tables() -%}
    {%- if not expected and not classified_candidates -%} {{ return("") }} {%- endif -%}

    {#- Every check runs before any ALTER, so a stale declaration writes nothing
        and the failure message is true on both paths. -#}
    {{ assert_sensitive_tag_targets_exist(expected, existing_source_columns()) }}
    {{ assert_classified_tables_exist(classified_candidates, existing_raw_tables()) }}

    {%- set current = current_sensitive_tags() -%}
    {%- set written = [] -%}
    {%- for key, declared in expected.items() -%}
        {%- if current.get(key) != declared["value"] -%}
            {{ set_sensitive_tag(key[0], key[1], key[2], key[3], declared["value"]) }}
            {%- do written.append(key) -%}
        {%- endif -%}
    {%- endfor -%}

    {%- set classified = apply_classified_tags(classified_candidates) -%}

    {{
        log(
            "sensitive tag apply: " ~ written
            | length ~ " written of " ~ expected
            | length ~ " declared pairs (" ~ source_pairs
            | length ~ " source, " ~ l2_pairs
            | length ~ " L2), " ~ classified
            | length ~ " of " ~ classified_candidates
            | length ~ " raw tables classified",
            info=True,
        )
    }}

    {{ return("") }}
{% endmacro %}


{#-
    The (catalog, schema) pairs whose raw tables this hook may tag, for the
    catalogs where source schemas sit beside schemas dbt builds into. Naming
    both means a stray declaration cannot widen what is written.
-#}
{% macro sensitive_tag_scope() %}
    {%- set scope = [
        ("goodparty_data_catalog", "airbyte_source"),
        ("goodparty_data_catalog", "airbyte_source_finance"),
        ("goodparty_data_catalog", "er_source"),
        ("goodparty_data_catalog", "archives"),
        ("goodparty_data_catalog", "source_dsar"),
        ("goodparty_data_catalog", "dbt_source"),
        ("segment_storage", "gp_api"),
        ("segment_storage", "web_app"),
    ] -%}
    {{ return(scope) }}
{% endmacro %}


{#-
    Catalogs where every schema is in scope, so a source landing in a new one
    needs no edit here. Membership follows the grant: transformer holds
    APPLY_TAG on all of `raw`, and a per-schema grant would fail the build
    instead of skipping.
-#}
{% macro sensitive_tag_scope_catalogs() %} {{ return(["raw"]) }} {% endmacro %}


{#-
    The one answer to "may the hook write this source's table?", asked by the
    graph walk, the reads below and the CI check.
-#}
{% macro is_sensitive_tag_in_scope(database, schema) %}
    {{
        return(
            database in sensitive_tag_scope_catalogs()
            or (database, schema) in sensitive_tag_scope()
        )
    }}
{% endmacro %}


{#- The same scope as a SQL predicate, over two information_schema columns. -#}
{% macro sensitive_tag_scope_filter(catalog_column, schema_column) %}
    {%- set clauses = [] -%}
    {%- for db in sensitive_tag_scope_catalogs() -%}
        {%- do clauses.append(catalog_column ~ " = '" ~ db ~ "'") -%}
    {%- endfor -%}
    {%- set pairs = [] -%}
    {%- for db, schema in sensitive_tag_scope() -%}
        {%- do pairs.append("('" ~ db ~ "', '" ~ schema ~ "')") -%}
    {%- endfor -%}
    {%- if pairs -%}
        {%- do clauses.append(
            "(" ~ catalog_column ~ ", " ~ schema_column ~ ") in (" ~ pairs
            | join(", ") ~ ")"
        ) -%}
    {%- endif -%}
    {{ return("(" ~ clauses | join(" or ") ~ ")") }}
{% endmacro %}


{#-
    The (catalog, schema) pairs the hook cannot reach, each with the one reason
    it stands, so an unreachable schema is named once rather than re-copied from
    the YAML every time a table lands in it. The check in `dbt/tests` reads this.
-#}
{% macro sensitive_tag_scope_exceptions() %}
    {%- set allowed = {
        (
            "gp_api_pg",
            "public",
        ): "federated, so nothing in this catalog can ever take a tag",
        (
            "goodparty_data_catalog",
            "model_predictions",
        ): "no APPLY_TAG; keep its tables unclassified until the ML move makes the schema taggable",
        (
            "goodparty_data_catalog",
            "scratch_l2_commercial",
        ): "until the file moves to raw; its marts carry their own tags",
    } -%}
    {{ return(allowed) }}
{% endmacro %}


{#-
    Raises with the exact pair, the file that declares it and the value, so the
    fix is a one-line YAML edit without a second query.

    Failing the whole build is deliberate. The alternative -- warn and skip the
    missing pairs -- would apply the rest and leave a declaration silently
    unapplied, so a column could read unmasked while the source still says it is
    sensitive. A build that stops leaves yesterday's data in place, which is
    recoverable; a mask that is quietly missing is not. A missing column is a
    declaration that has drifted from the loader, and that is a change worth
    stopping for.

    Both candidate sets are checked together before the first ALTER, so this
    message is true whichever pair is missing.
-#}
{% macro assert_sensitive_tag_targets_exist(expected, existing) %}
    {%- for key, declared in expected.items() -%}
        {%- if key not in existing -%}
            {%- set parts = key -%}
            {{
                exceptions.raise_compiler_error(
                    "sensitive tag apply: a declared source column is missing in prod.\n"
                    ~ "  "
                    ~ parts[0]
                    ~ "."
                    ~ parts[1]
                    ~ "."
                    ~ parts[2]
                    ~ "."
                    ~ parts[3]
                    ~ "\n"
                    ~ "  declared in "
                    ~ declared["file"]
                    ~ " (sensitive: "
                    ~ declared["value"]
                    ~ ")\n"
                    ~ "Nothing was applied. If the column was renamed, update the source YAML "
                    ~ "in the same change. If the source has not landed in prod yet, the "
                    ~ "declaration is ahead of the loader."
                )
            }}
        {%- endif -%}
    {%- endfor -%}
{% endmacro %}


{#- Existing (catalog, schema, table, column) tuples in scope, read once. -#}
{% macro existing_source_columns() %}
    {%- set rows = run_query(
        "select table_catalog, table_schema, table_name, column_name "
        ~ "from system.information_schema.columns "
        ~ "where "
        ~ sensitive_tag_scope_filter("table_catalog", "table_schema")
    ) -%}
    {%- set existing = {} -%}
    {%- for row in rows.rows -%}
        {%- do existing.update({(row[0], row[1], row[2], row[3]): true}) -%}
    {%- endfor -%}
    {{ return(existing) }}
{% endmacro %}


{#- Current sensitive value per (catalog, schema, table, column), read once. -#}
{% macro current_sensitive_tags() %}
    {%- set rows = run_query(
        "select catalog_name, schema_name, table_name, column_name, tag_value "
        ~ "from system.information_schema.column_tags "
        ~ "where tag_name = 'sensitive' "
        ~ "and "
        ~ sensitive_tag_scope_filter("catalog_name", "schema_name")
    ) -%}
    {%- set current = {} -%}
    {%- for row in rows.rows -%}
        {%- do current.update({(row[0], row[1], row[2], row[3]): row[4]}) -%}
    {%- endfor -%}
    {{ return(current) }}
{% endmacro %}


{#- Write one tag, or nothing when it already holds the declared value. -#}
{% macro set_sensitive_tag(catalog, schema, relation, column, value) %}
    {%- do run_query(
        "alter table `"
        ~ catalog
        ~ "`.`"
        ~ schema
        ~ "`.`"
        ~ relation
        ~ "` "
        ~ "alter column `"
        ~ column
        ~ "` set tags ('sensitive' = '"
        ~ value
        ~ "')"
    ) -%}
{% endmacro %}


{#-
    The raw tables declared as dbt sources: (catalog, schema, identifier). Only the
    whole-catalog scope, so a declaration in another catalog never classifies a
    table that dbt only reads.
-#}
{% macro declared_raw_source_tables() %}
    {%- set tables = {} -%}
    {%- for node in graph.sources.values() -%}
        {%- if node.database in sensitive_tag_scope_catalogs() -%}
            {%- do tables.update(
                {(node.database, node.schema, node.identifier): true}
            ) -%}
        {%- endif -%}
    {%- endfor -%}
    {{ return(tables.keys() | list) }}
{% endmacro %}


{#- Raw tables that already carry classified=true, read once. -#}
{% macro current_classified_tables() %}
    {%- set rows = run_query(
        "select catalog_name, schema_name, table_name "
        ~ "from system.information_schema.table_tags "
        ~ "where tag_name = 'classified' "
        ~ "and catalog_name in ("
        ~ sensitive_tag_scope_catalogs()
        | map("tojson")
        | join(", ") ~ ")"
    ) -%}
    {%- set tagged = {} -%}
    {%- for row in rows.rows -%}
        {%- do tagged.update({(row[0], row[1], row[2]): true}) -%}
    {%- endfor -%}
    {{ return(tagged) }}
{% endmacro %}


{#- Mark one raw table classified. -#}
{% macro set_classified_tag(catalog, schema, relation) %}
    {%- do run_query(
        "alter table `"
        ~ (catalog | replace("`", "``"))
        ~ "`.`"
        ~ (schema | replace("`", "``"))
        ~ "`.`"
        ~ (relation | replace("`", "``"))
        ~ "` set tags ('classified' = 'true')"
    ) -%}
{% endmacro %}


{#- The (catalog, schema, table) tuples the in-scope catalogs hold, read once. -#}
{% macro existing_raw_tables() %}
    {%- set rows = run_query(
        "select table_catalog, table_schema, table_name "
        ~ "from system.information_schema.tables "
        ~ "where table_catalog in ("
        ~ sensitive_tag_scope_catalogs()
        | map("tojson")
        | join(", ") ~ ")"
    ) -%}
    {%- set existing = {} -%}
    {%- for row in rows.rows -%}
        {%- do existing.update({(row[0], row[1], row[2]): true}) -%}
    {%- endfor -%}
    {{ return(existing) }}
{% endmacro %}


{#-
    Every declared raw table must exist before the first ALTER. A declaration
    ahead of its loader, or a name that drifted, fails the whole hook with the
    table named, the way a missing column does.
-#}
{% macro assert_classified_tables_exist(declared, existing) %}
    {%- set missing = [] -%}
    {%- for key in declared -%}
        {%- if key not in existing -%}
            {%- do missing.append(key[0] ~ "." ~ key[1] ~ "." ~ key[2]) -%}
        {%- endif -%}
    {%- endfor -%}
    {%- if missing -%}
        {{
            exceptions.raise_compiler_error(
                "sensitive tag apply: declared raw tables are missing in prod.\n  "
                ~ missing
                | join("\n  ")
                ~ "\nNothing was applied. If the table was renamed, update the sources YAML "
                ~ "in the same change. If it has not landed yet, the declaration is ahead "
                ~ "of the loader."
            )
        }}
    {%- endif -%}
{% endmacro %}


{#- Marks every declared raw table not already classified; returns those written. -#}
{% macro apply_classified_tags(declared) %}
    {%- set current_tables = current_classified_tables() -%}
    {%- set classified = [] -%}
    {%- for key in declared -%}
        {%- if key not in current_tables -%}
            {{ set_classified_tag(key[0], key[1], key[2]) }}
            {%- do classified.append(key) -%}
        {%- endif -%}
    {%- endfor -%}
    {{ return(classified) }}
{% endmacro %}


{#- The declared source columns, from the manifest's source column meta. -#}
{% macro declared_source_sensitive_tags() %}
    {%- set expected = {} -%}
    {%- for node in graph.sources.values() -%}
        {%- if is_sensitive_tag_in_scope(node.database, node.schema) -%}
            {%- for column_name, column in (node.columns or {}).items() -%}
                {%- set meta = (column.config or {}).get("meta") or {} -%}
                {%- set value = meta.get("sensitive") -%}
                {%- if value -%}
                    {#- The identifier, not the name: a source can point its
                        logical name at a dated physical table. -#}
                    {%- do expected.update(
                        {
                            (
                                node.database,
                                node.schema,
                                node.identifier,
                                column_name,
                            ): {
                                "value": value,
                                "file": node.original_file_path,
                            }
                        }
                    ) -%}
                {%- endif -%}
            {%- endfor -%}
        {%- endif -%}
    {%- endfor -%}
    {{ return(expected) }}
{% endmacro %}


{#-
    The L2 seed's columns on the raw voter-file tables. Only the `_uniform`
    tables carry them: the `_vote_history` tables have none of the 33 columns,
    so they are not candidates. The twice-daily job builds no models from these
    tables, but the hook walks the graph and tags the raw relations regardless.
-#}
{#-
    Resolved from the manifest rather than through ref(), because a ref() this
    deep inside a hook leaves dbt unable to infer the operation's dependencies
    and it fails parsing. The seed's schema follows the target, so the location
    has to be read from the parsed node rather than hardcoded.
-#}
{% macro l2_sensitive_tags_relation() %}
    {%- for node in graph.nodes.values() -%}
        {%- if node.resource_type == "seed" and node.name == "l2_sensitive_tags" -%}
            {{
                return(
                    "`"
                    ~ node.database
                    ~ "`.`"
                    ~ node.schema
                    ~ "`.`"
                    ~ node.alias
                    ~ "`"
                )
            }}
        {%- endif -%}
    {%- endfor -%}
    {{ return(none) }}
{% endmacro %}


{% macro declared_l2_sensitive_tags() %}
    {%- set seed_relation = l2_sensitive_tags_relation() -%}
    {%- if seed_relation is none -%} {{ return({}) }} {%- endif -%}
    {%- set seed_tags = {} -%}
    {%- if execute -%}
        {%- set results = run_query(
            "select column_name, sensitive from "
            ~ seed_relation
            ~ " order by column_name"
        ) -%}
        {%- for row in results.rows -%}
            {%- do seed_tags.update({row[0]: row[1]}) -%}
        {%- endfor -%}
    {%- endif -%}
    {%- if not seed_tags -%} {{ return({}) }} {%- endif -%}

    {%- set expected = {} -%}
    {%- for node in graph.sources.values() -%}
        {%- if node.database == "goodparty_data_catalog" and node.schema == "dbt_source" and node.name.startswith(
            "l2_s3_"
        ) and node.name.endswith(
            "_uniform"
        ) -%}
            {%- for column_name, value in seed_tags.items() -%}
                {%- do expected.update(
                    {
                        (
                            node.database,
                            node.schema,
                            node.name,
                            column_name,
                        ): {
                            "value": value,
                            "file": "seeds/l2_sensitive_tags.csv",
                        }
                    }
                ) -%}
            {%- endfor -%}
        {%- endif -%}
    {%- endfor -%}
    {{ return(expected) }}
{% endmacro %}
