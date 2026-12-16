-- Which districts each quote belongs to, one row per quote and district.
-- district_id is the same id that election-api positions and gp-api
-- organizations carry, so the app can look up quotes with no translation.
{{ config(materialized="table", liquid_clustered_by=["district_id"]) }}

with
    links as (
        select
            quote_id,
            district_id,
            false as is_synthetic,
            tier,
            event_date,
            cast(null as int) as slot,
            location_status,
            is_map_eligible
        from {{ ref("int__resident_quotes_real_links") }}
        union all
        select
            quote_id,
            district_id,
            true as is_synthetic,
            cast(null as int) as tier,
            cast(null as date) as event_date,
            slot,
            location_status,
            lat is not null as is_map_eligible
        from {{ ref("int__resident_quotes_synthetic") }}
    )

select
    quote_id,
    district_id,
    location_status,
    is_map_eligible,
    -- Best real quotes first (lowest tier, then most recent). A quote with no
    -- tier is unrated, so it goes last rather than first. Synthetic quotes keep
    -- their seeded order so the map shows the same ones on every run.
    row_number() over (
        partition by district_id, is_synthetic
        order by coalesce(tier, 9), event_date desc nulls last, slot, quote_id
    ) as display_rank
from links
