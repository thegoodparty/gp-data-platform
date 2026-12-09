select gloss_id, district_id, lat, lon, location_basis
from {{ source("resident_quotes", "pro_gloss_points_exact") }}
where lat is not null and lon is not null
