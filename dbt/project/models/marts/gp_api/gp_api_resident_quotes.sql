-- One row per resident quote shown on the Serve welcome map. A real quote has
-- one row and one fuzzed point, which can fall in many districts. A synthetic
-- quote is placed in a single district, so the same template words appear once
-- per district, each with its own id and point.
{{ config(materialized="table", liquid_clustered_by=["quote_id"]) }}

with
    -- A quote's gloss is the same in every district it falls in.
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
