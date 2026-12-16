select
    id,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    campaign_id,
    opportunities_run_id,
    opposition_run_id,
    opportunities_persisted_at::timestamp_ntz as opportunities_persisted_at,
    opposition_persisted_at::timestamp_ntz as opposition_persisted_at,
    opportunities_attempts,
    opposition_attempts,
    generation_started_at::timestamp_ntz as generation_started_at,
    previous_race_ids,
    race_id,
    tracker_bootstrapped,
    outreach_slack_posted_at::timestamp_ntz as outreach_slack_posted_at,
    generated_with_story,
    story_fingerprint,
    opposition_candidate_count,
    opposition_provenance_persisted_at::timestamp_ntz
    as opposition_provenance_persisted_at,
    opposition_regeneration_claimed_at::timestamp_ntz
    as opposition_regeneration_claimed_at,
    opportunities_regeneration_claimed_at::timestamp_ntz
    as opportunities_regeneration_claimed_at,
    opposition_dispatch_run_id,
    opportunities_dispatch_run_id
from {{ source("gp_api", "campaign_strategy") }}
