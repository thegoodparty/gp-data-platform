with
    source as (
        select
            * except (
                `admin_edited_at`,
                `approved_at`,
                `archived_at`,
                `canceled_at`,
                `candidate_edit_claimed_at`,
                `candidate_edited_at`,
                `canvass_requested_at`,
                `createdAt`,
                `date`,
                `denied_at`,
                `job_replace_claimed_at`,
                `job_replaced_at`,
                `send_claimed_at`,
                `updatedAt`
            ),
            cast(`admin_edited_at` as timestamp_ntz) as `admin_edited_at`,
            cast(`approved_at` as timestamp_ntz) as `approved_at`,
            cast(`archived_at` as timestamp_ntz) as `archived_at`,
            cast(`canceled_at` as timestamp_ntz) as `canceled_at`,
            cast(
                `candidate_edit_claimed_at` as timestamp_ntz
            ) as `candidate_edit_claimed_at`,
            cast(`candidate_edited_at` as timestamp_ntz) as `candidate_edited_at`,
            cast(`canvass_requested_at` as timestamp_ntz) as `canvass_requested_at`,
            cast(`createdAt` as timestamp_ntz) as `createdAt`,
            cast(`date` as timestamp_ntz) as `date`,
            cast(`denied_at` as timestamp_ntz) as `denied_at`,
            cast(`job_replace_claimed_at` as timestamp_ntz) as `job_replace_claimed_at`,
            cast(`job_replaced_at` as timestamp_ntz) as `job_replaced_at`,
            cast(`send_claimed_at` as timestamp_ntz) as `send_claimed_at`,
            cast(`updatedAt` as timestamp_ntz) as `updatedAt`
        from {{ source("gp_api", "outreach") }}
    ),
    renamed as (
        select
            {{ adapter.quote("id") }},
            {{ adapter.quote("date") }},
            {{ adapter.quote("name") }},
            {{ adapter.quote("error") }},
            {{ adapter.quote("title") }},
            {{ adapter.quote("script") }},
            {{ adapter.quote("status") }},
            {{ adapter.quote("message") }},
            {{ adapter.quote("createdAt") }},
            {{ adapter.quote("did_state") }},
            {{ adapter.quote("image_url") }},
            {{ adapter.quote("updatedAt") }},
            {{ adapter.quote("campaignId") }},
            {{ adapter.quote("organization_slug") }},
            {{ adapter.quote("project_id") }},
            {{ adapter.quote("identity_id") }},
            {{ adapter.quote("outreach_type") }},
            {{ adapter.quote("phone_list_id") }},
            {{ adapter.quote("audience_request") }},
            {{ adapter.quote("voter_file_filter_id") }},
            {{ adapter.quote("denied_at") }},
            {{ adapter.quote("denied_by") }},
            {{ adapter.quote("text_count") }},
            {{ adapter.quote("approved_at") }},
            {{ adapter.quote("approved_by") }},
            {{ adapter.quote("archived_at") }},
            {{ adapter.quote("canceled_at") }},
            {{ adapter.quote("canceled_by") }},
            {{ adapter.quote("denied_reason") }},
            {{ adapter.quote("did_npa_subset") }},
            {{ adapter.quote("admin_edited_at") }},
            {{ adapter.quote("admin_edited_by") }},
            {{ adapter.quote("canceled_by_admin") }},
            {{ adapter.quote("billable_text_count") }},
            {{ adapter.quote("campaign_outreach_id") }},
            {{ adapter.quote("canvass_requested_at") }},
            {{ adapter.quote("scheduled_local_date") }},
            {{ adapter.quote("scheduled_local_time") }},
            {{ adapter.quote("phone_banking_list_id") }},
            {{ adapter.quote("door_knocking_turf_id") }},
            {{ adapter.quote("campaign_plan_due_date") }},
            {{ adapter.quote("door_knocking_route_id") }},
            {{ adapter.quote("stripe_checkout_session_id") }}

        from source
    )
select *
from renamed
