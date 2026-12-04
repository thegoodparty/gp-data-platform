-- Every catalog a policy attaches to has its own copy of each governance
-- function, built from one macro. A build that selects only some of them, or
-- a copy replaced by hand, leaves the copies different, and a pseudonym that
-- differs between catalogs breaks cross-catalog joins with no error anywhere.
-- Fails on a missing copy, a differing body or a differing return type.
--
-- Prod only, after the copies are built: the raw and dev copies exist only there.
-- depends_on: {{ ref("pseudonym") }} {{ ref("redact") }} {{ ref("no_rows") }}
-- depends_on: {{ ref("raw_governance__pseudonym") }} {{ ref("raw_governance__redact") }} {{ ref("raw_governance__no_rows") }}
-- depends_on: {{ ref("dev_governance__pseudonym") }} {{ ref("dev_governance__redact") }} {{ ref("dev_governance__no_rows") }}
{{ config(enabled=(target.name == "prod")) }}

with
    expected as (
        select catalog, routine_name
        from (values ('goodparty_data_catalog'), ('raw'), ('dev')) as c(catalog)
        cross join (values ('pseudonym'), ('redact'), ('no_rows')) as r(routine_name)
    ),

    actual as (
        select
            routine_catalog as catalog,
            routine_name,
            sha2(concat(trim(routine_definition), ':', data_type), 256) as body_hash
        from system.information_schema.routines
        where
            routine_catalog in ('goodparty_data_catalog', 'raw', 'dev')
            and routine_schema = 'governance'
            and routine_name in ('pseudonym', 'redact', 'no_rows')
    )

select
    expected.routine_name,
    count(actual.catalog) as copies,
    count(distinct actual.body_hash) as distinct_bodies
from expected
left join
    actual
    on actual.catalog = expected.catalog
    and actual.routine_name = expected.routine_name
group by expected.routine_name
having count(actual.catalog) <> 3 or count(distinct actual.body_hash) <> 1
