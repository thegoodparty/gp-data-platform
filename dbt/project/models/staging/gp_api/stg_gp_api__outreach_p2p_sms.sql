select
    id,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    outreach_id,
    authorization_intent_id,
    authorized_amount_in_cents,
    captured_amount_in_cents,
    charge_intent_id,
    capture_before::timestamp_ntz as capture_before,
    pay_attempt,
    peerly_phone_list_id,
    settle_state,
    free_texts_applied,
    promo_covers_total,
    promo_discount_in_cents,
    promotion_code_id,
    promo_restored_at::timestamp_ntz as promo_restored_at
from {{ source("gp_api", "outreach_p2p_sms") }}
