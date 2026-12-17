select
    organization_slug,
    top_community_issues_completed_at::timestamp_ntz
    as top_community_issues_completed_at,
    trending_issues_completed_at::timestamp_ntz as trending_issues_completed_at,
    ordinance_completed_at::timestamp_ntz as ordinance_completed_at,
    ordinance_failed_at::timestamp_ntz as ordinance_failed_at
from {{ source("gp_api", "organization_legacy_agent_coverage") }}
