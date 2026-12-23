{{ config(materialized="sql") }}

-- The identifier mask for ABAC policies: a salted hash, like pseudonym, but
-- VARIANT-typed so a MAP, ARRAY or STRUCT column tagged sensitive=identifier
-- is nulled rather than failing the query. Strings hash to the same value as
-- pseudonym. Integers hash to a number, since a 64-character hash cannot cast
-- back to an integer column. The value is the first 32 bits of the hash modulo
-- 2^31-1, so it stays under the INT maximum: inside a VARIANT Databricks widens
-- every integer type to BIGINT and the mask cannot tell INT from LONG. That
-- leaves 31 bits, enough for joins on small id sets but far weaker than the
-- 256-bit hash strings get. This is a deliberate trade-off: the alternative is
-- null, which loses joinability on integer ids. Any other type comes back null.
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
when schema_of_variant(value) in ('BYTE', 'SHORT', 'INT', 'LONG', 'BIGINT')
then
    (
        select
            cast(
                cast(
                    conv(
                        substr(
                            sha2(concat(salt, ':', try_cast(value as string)), 256),
                            1,
                            8
                        ),
                        16,
                        10
                    ) as bigint
                )
                % 2147483647 as variant
            )
        from
            (
                select
                    (
                        select salt
                        from goodparty_data_catalog.governance.pseudonym_salt
                        where version = 1
                    ) as salt
            )
    )
else cast(null as variant) end
;
