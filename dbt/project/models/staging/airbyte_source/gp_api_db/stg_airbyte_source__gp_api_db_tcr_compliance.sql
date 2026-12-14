with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (
                `agentic_dispatch_attempted_at`,
                `campaign_id`,
                `created_at`,
                `cv_in_review_escalated_at`,
                `cv_never_reached_alerted_at`,
                `cv_validation_failed_at`,
                `cv_validation_overridden_at`,
                `cv_validation_transient_count`,
                `finalize_stalled_escalated_at`,
                `internal_testing_at`,
                `kickoff_sent_at`,
                `peerly_billing_blocked_at`,
                `peerly_cv_status_changed_at`,
                `peerly_profile_status_changed_at`,
                `peerly_submission_started_at`,
                `pin_sent_detected_at`,
                `profile_stalled_alerted_at`,
                `updated_at`,
                `usecase_submit_claimed_at`
            ),
            cast(
                `agentic_dispatch_attempted_at` as timestamp_ntz
            ) as `agentic_dispatch_attempted_at`,
            cast(`campaign_id` as bigint) as `campaign_id`,
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(
                `cv_in_review_escalated_at` as timestamp_ntz
            ) as `cv_in_review_escalated_at`,
            cast(
                `cv_never_reached_alerted_at` as timestamp_ntz
            ) as `cv_never_reached_alerted_at`,
            cast(
                `cv_validation_failed_at` as timestamp_ntz
            ) as `cv_validation_failed_at`,
            cast(
                `cv_validation_overridden_at` as timestamp_ntz
            ) as `cv_validation_overridden_at`,
            cast(
                `cv_validation_transient_count` as bigint
            ) as `cv_validation_transient_count`,
            cast(
                `finalize_stalled_escalated_at` as timestamp_ntz
            ) as `finalize_stalled_escalated_at`,
            cast(`internal_testing_at` as timestamp_ntz) as `internal_testing_at`,
            cast(`kickoff_sent_at` as timestamp_ntz) as `kickoff_sent_at`,
            cast(
                `peerly_billing_blocked_at` as timestamp_ntz
            ) as `peerly_billing_blocked_at`,
            cast(
                `peerly_cv_status_changed_at` as timestamp_ntz
            ) as `peerly_cv_status_changed_at`,
            cast(
                `peerly_profile_status_changed_at` as timestamp_ntz
            ) as `peerly_profile_status_changed_at`,
            cast(
                `peerly_submission_started_at` as timestamp_ntz
            ) as `peerly_submission_started_at`,
            cast(`pin_sent_detected_at` as timestamp_ntz) as `pin_sent_detected_at`,
            cast(
                `profile_stalled_alerted_at` as timestamp_ntz
            ) as `profile_stalled_alerted_at`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`,
            cast(
                `usecase_submit_claimed_at` as timestamp_ntz
            ) as `usecase_submit_claimed_at`
        from {{ source("gp_api", "tcr_compliance") }}
    ),
    renamed as (
        select
            {{ adapter.quote("id") }},
            {{ adapter.quote("ein") }},
            {{ adapter.quote("email") }},
            {{ adapter.quote("phone") }},
            {{ adapter.quote("status") }},
            {{ adapter.quote("created_at") }},
            {{ adapter.quote("filing_url") }},
            {{ adapter.quote("updated_at") }},
            {{ adapter.quote("campaign_id") }},
            {{ adapter.quote("tdlc_number") }},
            {{ adapter.quote("postalAddress") }},
            {{ adapter.quote("committee_name") }},
            {{ adapter.quote("website_domain") }},
            {{ adapter.quote("peerly_identity_id") }},
            {{ adapter.quote("peerly_registration_link") }},
            {{ adapter.quote("peerly_identity_profile_link") }},
            {{ adapter.quote("peerly_10dlc_brand_submission_key") }}

        from source
    )
select *
from renamed
