-- One row per quote for the Serve welcome map.
--
-- A real quote has one map point, and that point can sit inside several
-- districts (a city, its county, its state), so one row serves all of them.
-- A synthetic quote gets a different random point in each district it is used
-- in, so the same words appear once per district, each with its own id.
{{ config(materialized="table", liquid_clustered_by=["quote_id"]) }}

with
    -- The source repeats a quote's text on every district row it links to,
    -- so any one copy will do.
    real_text as (
        select quote_id, any_value(quote) as quote
        from {{ ref("stg_resident_quotes__real_quote_districts") }}
        group by 1
    ),

    real_quotes as (
        select
            l.quote_id,
            false as is_synthetic,
            any_value(t.quote) as quote,
            any_value(l.source) as source,
            any_value(l.tier) as tier,
            any_value(l.topic) as topic,
            any_value(l.lat) as lat,
            any_value(l.lon) as lon
        from {{ ref("int__resident_quotes_real_links") }} as l
        inner join real_text as t on t.quote_id = l.quote_id
        group by 1
    ),

    synthetic_quotes as (
        select
            quote_id,
            true as is_synthetic,
            quote,
            'synthetic' as source,
            cast(null as int) as tier,
            topic,
            lat,
            lon
        from {{ ref("int__resident_quotes_synthetic") }}
    )

select *
from real_quotes
union all
select *
from synthetic_quotes
