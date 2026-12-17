select
    id,
    campaign_id,
    buyer_user_id,
    kind,
    plan,
    amount_cents,
    credit_granted_cents,
    stripe_checkout_session_id,
    stripe_payment_intent_id,
    payment_method_type,
    status,
    refunded_at::timestamp_ntz as refunded_at,
    refunded_by_user_id,
    created_at::timestamp_ntz as created_at
from {{ source("gp_api", "campaign_plan_purchase") }}
