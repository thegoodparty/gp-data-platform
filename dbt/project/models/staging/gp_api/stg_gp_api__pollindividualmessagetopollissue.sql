-- Prisma's implicit many-to-many table: A is the poll message, B the poll issue.
select `A` as poll_individual_message_id, `B` as poll_issue_id
from {{ source("gp_api", "_pollindividualmessagetopollissue") }}
