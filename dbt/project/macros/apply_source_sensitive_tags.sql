{#-
    Stamps `sensitive` on the raw-table columns the source YAML and the L2
    seed declare, so tag propagation has something to carry the masks down
    from. `dbt build` never alters a source relation, so the declarations would
    otherwise stay declarative forever.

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

    The two candidate sets -- source declarations and L2 seed columns -- are
    built first, checked together, and only then written, so a failure on either
    one leaves nothing applied.

    The scope is two lists, both read by the check in `dbt/tests`: catalog and
    schema pairs for the catalogs whose source tables sit among schemas dbt also
    builds into, and whole catalogs for the one whose schemas are all sources.
    A declaration outside both is refused in CI rather than skipped here.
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
    {%- if not expected -%} {{ return("") }} {%- endif -%}

    {#- Every check runs before any ALTER, so a stale declaration writes nothing
        and the failure message is true on both paths. -#}
    {{ assert_sensitive_tag_targets_exist(expected, existing_source_columns()) }}

    {%- set current = current_sensitive_tags() -%}
    {%- set written = [] -%}
    {%- for key, declared in expected.items() -%}
        {%- if current.get(key) != declared["value"] -%}
            {{ set_sensitive_tag(key[0], key[1], key[2], key[3], declared["value"]) }}
            {%- do written.append(key) -%}
        {%- endif -%}
    {%- endfor -%}

    {{
        log(
            "sensitive tag apply: " ~ written
            | length ~ " written of " ~ expected
            | length ~ " declared pairs (" ~ source_pairs
            | length ~ " source, " ~ l2_pairs
            | length ~ " L2)",
            info=True,
        )
    }}

    {{ return("") }}
{% endmacro %}


{#-
    Every (catalog, schema) whose raw tables this hook may tag, named pair by
    pair. A catalog belongs here when only some of its schemas hold source
    tables: segment_storage holds two such schemas out of many, and
    goodparty_data_catalog holds the source schemas beside every schema dbt
    builds into. The database is part of the key and part of the filter, so a
    stray declaration cannot widen this either: the source YAML also declares
    tagged columns in the federated gp_api_pg catalog, which no ALTER here can
    reach, and naming catalog and schema together is what keeps it unwritten.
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
    Catalogs where every schema is in scope, so a source that lands in a new
    schema there is tagged by the next build with no edit to the list above.
    `raw` holds one schema per source, a source moving in lands as a new schema
    every time, and the gp-api app database is the next one to arrive.

    Membership follows the grant, not convenience: transformer holds APPLY_TAG
    on the whole `raw` catalog, which is what lets a schema named nowhere in
    this file be written. A catalog whose APPLY_TAG is per schema does not
    belong here, because a schema missing the grant would fail the build where
    the list above would simply skip it.
-#}
{% macro sensitive_tag_scope_catalogs() %} {{ return(["raw"]) }} {% endmacro %}


{#-
    The one answer to "may the hook write this source's table?", asked by the
    graph walk, the two reads below and the CI guard, so none of them can
    disagree about the scope.
-#}
{% macro is_sensitive_tag_in_scope(database, schema) %}
    {{
        return(
            database in sensitive_tag_scope_catalogs()
            or (database, schema) in sensitive_tag_scope()
        )
    }}
{% endmacro %}


{#-
    The same scope as a SQL predicate, for an information_schema filter over its
    catalog and schema columns.
-#}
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
    The declarations the hook cannot write, named table by table and column by
    column, each group with the one reason it stands. The check in `dbt/tests`
    reads this list.

    Exact declarations rather than whole (catalog, schema) pairs, because these
    are holes with owners, not permissions: `model_predictions` gains a dated
    table most months, and a pair-level exemption would wave the new one through
    with its names and contact details until someone noticed. A table added
    under one of these schemas fails CI and has to be looked at.

    The reasons are one line each:
      - gp_api_pg: federated, so no ALTER here reaches it; its ticket owns it.
      - scratch_l2_commercial: out of scope until the file moves to raw, and its
        marts carry their own tags since #1452.
      - model_predictions: no APPLY_TAG on the schema, so the hook cannot write
        it; making that reachable is a Terraform change, not this one.
-#}
{% macro sensitive_tag_scope_exceptions() %}
    {%- set allowed = {
        (
            "goodparty_data_catalog",
            "model_predictions",
            "candidacy_ddhq_matches_20250826",
        ): [
            "embedding_text",
            "first_name",
            "full_name",
            "last_name",
            "llm_reasoning",
            "top_10_candidates",
        ],
        (
            "goodparty_data_catalog",
            "model_predictions",
            "candidacy_ddhq_matches_20250909",
        ): [
            "embedding_text",
            "first_name",
            "full_name",
            "last_name",
            "llm_reasoning",
            "top_10_candidates",
        ],
        (
            "goodparty_data_catalog",
            "model_predictions",
            "candidacy_ddhq_matches_20250916",
        ): [
            "embedding_text",
            "first_name",
            "full_name",
            "last_name",
            "llm_reasoning",
            "top_10_candidates",
        ],
        (
            "goodparty_data_catalog",
            "model_predictions",
            "candidacy_ddhq_matches_20251016",
        ): [
            "embedding_text",
            "first_name",
            "full_name",
            "last_name",
            "llm_reasoning",
            "top_10_candidates",
        ],
        (
            "goodparty_data_catalog",
            "model_predictions",
            "candidacy_ddhq_matches_20251112",
        ): [
            "embedding_text",
            "first_name",
            "full_name",
            "last_name",
            "llm_prompt",
            "llm_reasoning",
            "llm_response",
            "top_10_candidates",
        ],
        (
            "goodparty_data_catalog",
            "model_predictions",
            "candidacy_ddhq_matches_20251201",
        ): [
            "embedding_text",
            "first_name",
            "full_name",
            "last_name",
            "llm_prompt",
            "llm_reasoning",
            "llm_response",
            "top_10_candidates",
        ],
        (
            "goodparty_data_catalog",
            "model_predictions",
            "candidacy_ddhq_matches_20251202",
        ): [
            "embedding_text",
            "first_name",
            "full_name",
            "last_name",
            "llm_prompt",
            "llm_reasoning",
            "llm_response",
            "top_10_candidates",
        ],
        (
            "goodparty_data_catalog",
            "scratch_l2_commercial",
            "l2_commercial_20260912_mi",
        ): [
            "BirthDate",
            "Cell_Phone",
            "DOB_Day",
            "Delivery_Point_Check_Digit",
            "Fname",
            "House_Number",
            "IP1",
            "IP2",
            "IP3",
            "IP4",
            "IP5",
            "Landline_Phone_Number",
            "Latitude",
            "Legal_BriefDescription",
            "LikelyRecentEmployment_Email",
            "Lname",
            "Longitude",
            "MAID1",
            "MAID2",
            "MAID3",
            "MAID4",
            "MAID5",
            "Mname",
            "PreviousAddress_PrimaryAddress",
            "PreviousAddress_SecondaryAddress",
            "Primary_Address",
            "Secondary_Address",
            "Unit_Designator_Number",
        ],
        ("gp_api_pg", "public", "contact_upload_match"): [
            "address_line",
            "cell_phone",
            "email",
            "first_name",
            "landline",
            "last_name",
        ],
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


{#- The declared source columns, from the manifest's source column meta. -#}
{% macro declared_source_sensitive_tags() %}
    {%- set expected = {} -%}
    {%- for node in graph.sources.values() -%}
        {%- if is_sensitive_tag_in_scope(node.database, node.schema) -%}
            {%- for column_name, column in (node.columns or {}).items() -%}
                {%- set meta = (column.config or {}).get("meta") or {} -%}
                {%- set value = meta.get("sensitive") -%}
                {%- if value -%}
                    {#- The identifier, not the name: a source may point its
                        logical name at a dated physical table, and the hook
                        writes to the physical one. -#}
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
