{{ config(enabled=var("techspeed_native_landing_enabled", false)) }}

-- Parked native Sheet reader for the fixed raw.techspeed.candidates interface.
-- Existing Airbyte staging stays untouched until the production gates pass.
with
    landed as (
        {{
            techspeed_candidates_landed(
                source("techspeed", "candidates"), ref("clean_states")
            )
        }}
    )

select
    * except (
        phone,
        phone_normalized,
        invalid_reason,
        state_normalized,
        has_non_url_phone_label
    ),
    phone_normalized as phone
from landed
where
    invalid_reason is null
    and {{
        dsar_not_suppressed_via_br_candidacy(
            "ballotready_race_id",
            "first_name",
            clean_techspeed_last_name("last_name"),
        )
    }}
