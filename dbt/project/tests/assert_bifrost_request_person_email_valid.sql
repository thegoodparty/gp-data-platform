-- A row naming a person but yielding no valid one would split one engineer
-- into two buckets and understate every total, so this errors. A key name
-- with no "@" names no one (a shared or setup key): staging leaves it null and
-- the mart counts it as unattributed, the same as a key-less request.
-- Selects the id only: a failure output must carry no email or key name.
select request_id
from {{ ref("stg_airflow_source__bifrost_request_log") }}
where
    -- Blank is not identity: staging nullifs the gateway user first, and a
    -- blank key name has no "@".
    (nullif(trim(user_name), '') is not null or virtual_key_name like '%@%')
    and (
        person_email is null
        or not person_email rlike '^[a-z0-9._%+-]+@goodparty[.]org$'
    )
