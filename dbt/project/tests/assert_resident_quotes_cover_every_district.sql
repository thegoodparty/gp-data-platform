-- Every district the Serve welcome can ask for has a quote the map can show,
-- except a district with no geocoded voter, where no pin can be placed.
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
