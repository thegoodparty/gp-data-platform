with
    source as (
        select
            * except (
                `created_at`,
                `date_verified`,
                `free_texts_offer_redeemed_at`,
                `updated_at`
            ),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`date_verified` as timestamp_ntz) as `date_verified`,
            cast(
                `free_texts_offer_redeemed_at` as timestamp_ntz
            ) as `free_texts_offer_redeemed_at`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
        from {{ source("gp_api", "campaign") }}
    ),
    renamed as (
        select
            {{ adapter.quote("id") }},
            {{ adapter.quote("data") }},
            {{ adapter.quote("slug") }},
            {{ adapter.quote("tier") }},
            {{ adapter.quote("is_pro") }},
            {{ adapter.quote("details") }},
            {{ adapter.quote("did_win") }},
            {{ adapter.quote("is_demo") }},
            {{ adapter.quote("user_id") }},
            {{ adapter.quote("is_active") }},
            {{ adapter.quote("created_at") }},
            {{ adapter.quote("updated_at") }},
            {{ adapter.quote("is_verified") }},
            {{ adapter.quote("date_verified") }},
            {{ adapter.quote("vendor_ts_data") }},
            {{ adapter.quote("completed_task_ids") }},
            {{ adapter.quote("organization_slug") }}

        from source
    )
select *
from renamed
where {{ dsar_not_suppressed("user_id", "gp_api_user_id") }}
