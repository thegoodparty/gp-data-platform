-- Prisma's implicit many-to-many table: A is the campaign, B the top issue.
select `A` as campaign_id, `B` as top_issue_id
from {{ source("gp_api", "_campaigntotopissue") }}
