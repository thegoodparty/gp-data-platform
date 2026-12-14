-- The latest complete weekly listing of every BallotReady race with an election on or
-- after the listing's run date. extract_ballotready lands a marker (requested_id 0,
-- null payload) only once the listing pages to the end and passes its shrink guard, so
-- the races sharing that marker's extracted_at are every future race BallotReady still
-- has. A future race missing from it was deleted or moved upstream. Until a
-- first listing completes, nothing.
{#- Empty until the DAG has created its landing table; dbt and the DAG deploy separately. -#}
{% set landed_source = source("airflow_source", "ballotready_race_future_raw") %}
{% set has_landed = (
    execute
    and adapter.get_relation(
        database=landed_source.database,
        schema=landed_source.schema,
        identifier=landed_source.identifier,
    )
    is not none
) %}
{% if has_landed %}
    with
        raw as (select * from {{ landed_source }}),

        last_complete as (
            select max(extracted_at) as extracted_at
            from raw
            where requested_id = 0 and payload is null
        )

    select
        raw.requested_id as database_id,
        max(raw.extracted_at) as listed_at,
        max(raw.loaded_at) as loaded_at
    from raw
    inner join last_complete on raw.extracted_at = last_complete.extracted_at
    where raw.payload is not null
    group by raw.requested_id
{% else %}
    select
        cast(null as bigint) as database_id,
        cast(null as timestamp) as listed_at,
        cast(null as timestamp) as loaded_at
    where false
{% endif %}
