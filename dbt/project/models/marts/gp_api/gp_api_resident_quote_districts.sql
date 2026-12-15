-- Which districts each resident quote belongs to, one row per quote and
-- district. district_id is the election database's district id, which every
-- position in election-api carries, so a position's quotes are those linked to
-- its district.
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
    -- Order within the district among quotes of the same kind: real by tier
    -- then newest, synthetic by slot.
    row_number() over (
        partition by district_id, is_synthetic
        order by tier, event_date desc nulls last, slot, quote_id
    ) as display_rank
from links
