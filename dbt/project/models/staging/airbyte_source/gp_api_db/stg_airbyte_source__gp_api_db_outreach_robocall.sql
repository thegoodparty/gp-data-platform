-- callback_number (a phone number) and the Stripe ids are left out on purpose:
-- analysis does not need them.
with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (
                `amount_in_cents`,
                `authorized_amount_in_cents`,
                `backlog_alerted_at`,
                `billable_count`,
                `callhub_expiration_date`,
                `callhub_starting_date`,
                `capture_before`,
                `captured_amount_in_cents`,
                `completed_call_count`,
                `completion_polled_at`,
                `compliance_passed_at`,
                `created_at`,
                `dialed_at`,
                `dialing_started_at`,
                `id`,
                `last_reminder_sent_at`,
                `outreach_id`,
                `overdue_alerted_at`,
                `pay_attempt`,
                `pool_freed_at`,
                `promo_discount_in_cents`,
                `promo_redeemed_at`,
                `staged_calls_per_minute`,
                `updated_at`
            ),
            cast(`amount_in_cents` as bigint) as `amount_in_cents`,
            cast(
                `authorized_amount_in_cents` as bigint
            ) as `authorized_amount_in_cents`,
            cast(`backlog_alerted_at` as timestamp_ntz) as `backlog_alerted_at`,
            cast(`billable_count` as bigint) as `billable_count`,
            cast(
                `callhub_expiration_date` as timestamp_ntz
            ) as `callhub_expiration_date`,
            cast(`callhub_starting_date` as timestamp_ntz) as `callhub_starting_date`,
            cast(`capture_before` as timestamp_ntz) as `capture_before`,
            cast(`captured_amount_in_cents` as bigint) as `captured_amount_in_cents`,
            cast(`completed_call_count` as bigint) as `completed_call_count`,
            cast(`completion_polled_at` as timestamp_ntz) as `completion_polled_at`,
            cast(`compliance_passed_at` as timestamp_ntz) as `compliance_passed_at`,
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`dialed_at` as timestamp_ntz) as `dialed_at`,
            cast(`dialing_started_at` as timestamp_ntz) as `dialing_started_at`,
            cast(`id` as bigint) as `id`,
            cast(`last_reminder_sent_at` as timestamp_ntz) as `last_reminder_sent_at`,
            cast(`outreach_id` as bigint) as `outreach_id`,
            cast(`overdue_alerted_at` as timestamp_ntz) as `overdue_alerted_at`,
            cast(`pay_attempt` as bigint) as `pay_attempt`,
            cast(`pool_freed_at` as timestamp_ntz) as `pool_freed_at`,
            cast(`promo_discount_in_cents` as bigint) as `promo_discount_in_cents`,
            cast(`promo_redeemed_at` as timestamp_ntz) as `promo_redeemed_at`,
            cast(`staged_calls_per_minute` as bigint) as `staged_calls_per_minute`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
        from {{ source("gp_api", "outreach_robocall") }}
    ),
    renamed as (
        select
            {{ adapter.quote("id") }},
            {{ adapter.quote("outreach_id") }},
            {{ adapter.quote("created_at") }},
            {{ adapter.quote("updated_at") }},
            {{ adapter.quote("settle_state") }},
            {{ adapter.quote("audio_key") }},
            {{ adapter.quote("billable_count") }},
            {{ adapter.quote("amount_in_cents") }},
            {{ adapter.quote("authorized_amount_in_cents") }},
            {{ adapter.quote("captured_amount_in_cents") }},
            {{ adapter.quote("pay_attempt") }},
            {{ adapter.quote("capture_before") }},
            {{ adapter.quote("promo_code") }},
            {{ adapter.quote("promo_discount_in_cents") }},
            {{ adapter.quote("promo_redeemed_at") }},
            {{ adapter.quote("promo_covers_total") }},
            {{ adapter.quote("callhub_campaign_pk_str") }},
            {{ adapter.quote("staged_calls_per_minute") }},
            {{ adapter.quote("callhub_starting_date") }},
            {{ adapter.quote("callhub_expiration_date") }},
            {{ adapter.quote("compliance_passed_at") }},
            {{ adapter.quote("compliance_audio_etag") }},
            {{ adapter.quote("dialing_started_at") }},
            {{ adapter.quote("dialed_at") }},
            {{ adapter.quote("permanent_send_failure") }},
            {{ adapter.quote("completed_call_count") }},
            {{ adapter.quote("completion_polled_at") }},
            {{ adapter.quote("pool_freed_at") }},
            {{ adapter.quote("overdue_alerted_at") }},
            {{ adapter.quote("backlog_alerted_at") }},
            {{ adapter.quote("last_reminder_sent_at") }}
        from source
    )
select *
from renamed
