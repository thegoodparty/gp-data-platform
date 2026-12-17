select
    id,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    outreach_id,
    channel,
    state,
    stripe_customer_id,
    payment_method_id,
    payment_intent_id,
    hold_attempt,
    estimate_cents,
    authorized_cents,
    captured_cents,
    capture_before::timestamp_ntz as capture_before,
    claimed_at::timestamp_ntz as claimed_at,
    release_requested,
    decline_code
from {{ source("gp_api", "outreach_payment_hold") }}
