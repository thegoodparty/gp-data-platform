{#
  The bodies of the mask and row-filter functions, shared by the copy in each
  catalog a policy attaches to. A policy can only name a function in its own
  catalog, so raw and dev each get a copy; every copy reads the one salt in the
  prod governance schema, so a value hashes alike whichever catalog masked it.
#}
{% macro governance_pseudonym_body() -%}
    create or replace function {{ this }} (value string)
    returns string deterministic
    return
        sha2(
            concat(
                (
                    select salt from goodparty_data_catalog.governance.pseudonym_salt
                    where version = 1
                ),
                ':',
                lower(trim(value))
            ),
            256
        )
{%- endmacro %}

{% macro governance_redact_body() -%}
    create or replace function {{ this }} (value string)
    returns string deterministic
    return cast(null as string)
{%- endmacro %}

{% macro governance_no_rows_body() -%}
    create or replace function {{ this }} () returns boolean deterministic return false
{%- endmacro %}
