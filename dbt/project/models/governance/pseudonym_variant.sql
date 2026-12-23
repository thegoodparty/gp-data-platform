{{ config(materialized="sql") }}

-- The identifier mask for ABAC policies: a salted hash, like pseudonym, but
-- VARIANT-typed so a MAP, ARRAY or STRUCT column tagged sensitive=identifier
-- is nulled rather than failing the query. Strings hash to the same value as
-- pseudonym; anything else comes back null, since a hash string cannot be cast
-- back to a numeric or complex column type.
create or replace function {{ this }} (value variant)
returns variant deterministic
return
    case
    when schema_of_variant(value) = 'STRING'
    then sha2(
        concat(
            (
                select salt from goodparty_data_catalog.governance.pseudonym_salt
                where version = 1
            ),
            ':',
            lower(trim(try_cast(value as string)))
        ),
        256
    )::variant
else cast(null as variant) end
;
