-- The identifier mask's integer branch depends on three things that would
-- otherwise fail silently: schema_of_variant naming each integer type
-- (BYTE/SHORT/INT/LONG/BIGINT), the hash staying inside the INT maximum, and
-- the result being deterministic and distinct per input. Fails on any row.
-- Complex values (an ARRAY or OBJECT variant) must come back null.
with
    cases as (
        select
            'string matches pseudonym' as check_name,
            cast({{ ref("pseudonym_variant") }} (cast('Hello ' as variant)) as string)
            = {{ ref("pseudonym") }} ('Hello ') as ok
        union all
        select
            'long in int range',
            cast({{ ref("pseudonym_variant") }} (cast(5551234567 as bigint)) as bigint)
            between 0 and 2147483647
        union all
        select
            'int at max in int range',
            cast({{ ref("pseudonym_variant") }} (cast(2147483647 as int)) as bigint)
            between 0 and 2147483647
        union all
        select
            'same input deterministic',
            cast(
                {{ ref("pseudonym_variant") }} (cast(5551234567 as bigint)) as bigint
            ) = cast(
                {{ ref("pseudonym_variant") }} (cast(5551234567 as bigint)) as bigint
            )
        union all
        select
            'different inputs differ',
            cast(
                {{ ref("pseudonym_variant") }} (cast(5551234567 as bigint)) as bigint
            ) <> cast(
                {{ ref("pseudonym_variant") }} (cast(5551234568 as bigint)) as bigint
            )
        union all
        select
            'array returns null',
            {{ ref("pseudonym_variant") }} (cast(parse_json('[1,2]') as variant))
            is null
    )

-- `not ok` alone skips a null, which is what a null-returning mask makes the
-- comparisons above evaluate to, so a null fails here too.
select *
from cases
where not coalesce(ok, false)
