with source as (select * from {{ source("ddhq", "elections_reported_races") }})

select
    _file_metadata.file_modification_time as source_file_modified_at,
    cast(race_id as int) as ddhq_race_id,
    state as state_postal_code,
    race_name,
    cast(election_date as date) as election_date,
    election_type,
    lower(
        {{
            derive_election_stage(
                "lower(election_type) like '%primary%'",
                "lower(election_type) like '%runoff%'",
                "election_type",
            )
        }}
    ) as election_stage,
    election_stage like '%special%' as is_special
from source
