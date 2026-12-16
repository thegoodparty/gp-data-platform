-- Every district has at least one quote the map can show. Districts with no
-- voter locations are skipped, because there is nowhere to put a pin.
select d.district_id
from {{ ref("int__resident_quotes_districts") }} as d
left anti join
    {{ ref("gp_api_resident_quote_districts") }} as l
    on l.district_id = d.district_id
    and l.is_map_eligible
where
    exists (
        select 1
        from {{ ref("int__people_api__district_h3_cell_counts") }} as c
        where c.district_id = d.district_id and c.h3_index is not null
    )
    or d.district_type = 'State'
