{{ config(enabled=var("techspeed_native_landing_enabled", false)) }}

-- TechSpeed native Sheet rows that fail validation: existing invalid-row
-- pattern with a stable reason and source file metadata.
with
    landed as (
        {{
            techspeed_candidates_landed(
                source("techspeed", "candidates"), ref("clean_states")
            )
        }}
    )

select * except (state_normalized)
from landed
where
    invalid_reason is not null
    and {{
        dsar_not_suppressed_via_br_candidacy(
            "ballotready_race_id",
            "first_name",
            clean_techspeed_last_name("last_name"),
        )
    }}
