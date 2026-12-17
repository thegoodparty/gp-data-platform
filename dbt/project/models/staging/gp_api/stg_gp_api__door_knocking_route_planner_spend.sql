select
    id,
    occurred_at::timestamp_ntz as occurred_at,
    organization_slug,
    door_knocking_turf_id,
    waypoints,
    credits
from {{ source("gp_api", "door_knocking_route_planner_spend") }}
