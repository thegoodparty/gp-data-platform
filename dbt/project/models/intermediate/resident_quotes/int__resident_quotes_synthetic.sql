-- Written example quotes that fill each district up to the number the map
-- shows, when it does not have enough real ones. The quotes mention no place,
-- so the same ten work in any district.
--
-- Each quote needs a map point inside the district. We have no district
-- boundary shapes, so we use H3 cells instead: hexagons on a map grid, which
-- the voter-density map already counts voters in for each district. A quote is
-- placed at a random spot inside one of those cells.
--
-- Smaller hexagons are preferred, because the pin then lands closer to where
-- people actually live. We prefer cells with at least 10 voters, the same
-- privacy threshold the voter-density map uses, and only fall back to smaller
-- cells when a district has too few. That fallback is safe because a synthetic
-- pin is not about any real person.
--
-- States have no voter rows of their own, so they use their counties' cells.
-- A district with no voter locations at all gets quotes without a point.
--
-- Choices are made with a hash of the district id instead of a random number,
-- so a district keeps the same quotes and pins on every run.
{% set map_size = var("resident_quotes_map_size") %}
{% set k = var("voter_density_k") %}

with
    districts as (select * from {{ ref("int__resident_quotes_districts") }}),

    real_on_map as (
        select district_id, count(*) as n_real
        from {{ ref("int__resident_quotes_real_links") }}
        where is_map_eligible
        group by 1
    ),

    real_text as (
        select distinct district_id, text_key
        from {{ ref("int__resident_quotes_real_links") }}
    ),

    needs as (
        select
            d.district_id,
            d.district_type,
            d.state,
            greatest({{ map_size }} - coalesce(r.n_real, 0), 0) as n_needed
        from districts as d
        left join real_on_map as r on r.district_id = d.district_id
    ),

    picked_quotes as (
        select
            n.district_id,
            a.quote_id as template_id,
            a.quote,
            a.topic,
            row_number() over (
                partition by n.district_id
                order by xxhash64(n.district_id, a.quote_id, 'rq1')
            ) as slot,
            n.n_needed
        from needs as n
        cross join {{ ref("stg_resident_quotes__anytown_quotes") }} as a
        left anti join
            real_text as t
            on t.district_id = n.district_id
            and t.text_key = {{ resident_quote_text_key("a.quote") }}
        where n.n_needed > 0
        qualify slot <= n.n_needed
    ),

    own_cells as (
        select c.district_id, c.resolution, c.h3_index, c.voter_count
        from {{ ref("int__people_api__district_h3_cell_counts") }} as c
        inner join needs as n on n.district_id = c.district_id
        where c.h3_index is not null and n.n_needed > 0
    ),

    state_cells as (
        select
            s.district_id, c.resolution, c.h3_index, sum(c.voter_count) as voter_count
        from needs as s
        inner join
            {{ ref("m_people_api__district") }} as county
            on county.state = s.state
            and county.type = 'County'
        inner join
            {{ ref("int__people_api__district_h3_cell_counts") }} as c
            on c.district_id = county.id
        left anti join own_cells as o on o.district_id = s.district_id
        where s.district_type = 'State' and s.n_needed > 0 and c.h3_index is not null
        group by all
    ),

    cells as (
        select *
        from own_cells
        union all
        select *
        from state_cells
    ),

    resolution_counts as (
        select
            c.district_id,
            c.resolution,
            count_if(c.voter_count >= {{ k }}) as n_k_cells,
            any_value(n.n_needed) as n_needed
        from cells as c
        inner join needs as n on n.district_id = c.district_id
        group by 1, 2
    ),

    -- Pick the smallest hexagon size that has a 10-voter cell for every quote.
    -- If there is none, the smallest size with any 10-voter cell. If there is
    -- none of those either, the smallest size there is.
    resolution_choice as (
        select
            district_id,
            coalesce(
                max(resolution) filter (where n_k_cells >= n_needed),
                max(resolution) filter (where n_k_cells > 0),
                max(resolution)
            ) as resolution,
            max(n_k_cells) > 0 as use_k_cells
        from resolution_counts
        group by 1
    ),

    ranked_cells as (
        select
            c.district_id,
            c.resolution,
            c.h3_index,
            row_number() over (
                partition by c.district_id
                order by xxhash64(c.district_id, c.h3_index, 'rq1')
            ) as cell_rank,
            count(*) over (partition by c.district_id) as n_cells
        from cells as c
        inner join
            resolution_choice as r
            on r.district_id = c.district_id
            and r.resolution = c.resolution
            and (not r.use_k_cells or c.voter_count >= {{ k }})
    ),

    placed as (
        select
            q.*,
            c.resolution,
            c.h3_index,
            split(
                regexp_extract(h3_centeraswkt(c.h3_index), 'POINT\\(([^)]+)\\)', 1), ' '
            ) as centroid,
            -- How far the pin may move from the cell's centre: a third of the
            -- hexagon's side length, converted from metres to degrees. That
            -- keeps every pin inside its hexagon.
            case
                c.resolution when 6 then 3725 when 7 then 1406 when 8 then 531 else 201
            end
            / 111320
            / 3 as jitter_deg,
            (xxhash64(q.district_id, q.template_id, 'lat') % 1000000)
            / 1000000.0 as u_lat,
            (xxhash64(q.district_id, q.template_id, 'lon') % 1000000)
            / 1000000.0 as u_lon
        from picked_quotes as q
        left join
            ranked_cells as c
            on c.district_id = q.district_id
            and c.cell_rank = ((q.slot - 1) % c.n_cells) + 1
    )

select
    concat(template_id, '_', xxhash64(district_id, template_id, 'rq1')) as quote_id,
    template_id,
    district_id,
    quote,
    topic,
    slot,
    resolution as h3_resolution,
    if(h3_index is null, 'no_location', 'in_district_cell') as location_status,
    cast(centroid[1] as double) + u_lat * jitter_deg as lat,
    cast(centroid[0] as double)
    + u_lon * jitter_deg / cos(radians(cast(centroid[1] as double))) as lon
from placed
