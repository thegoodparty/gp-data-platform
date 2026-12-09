-- Kept under its S3 name so its readers, and research's queries, are unchanged now
-- that the
-- BallotReady S3 files have stopped: it reads the same columns rebuilt from the
-- GraphQL API.
-- The file itself stays readable at the ballotready_s3 sources for comparison.
{{ config(materialized="view") }}

select *
from {{ ref("int__ballotready_api_office_holders") }}
-- The suppression the S3 model applied; the register is the DSAR control for these
-- rows.
where {{ dsar_br_not_suppressed("br_candidate_id", "br_candidacy_id") }}
