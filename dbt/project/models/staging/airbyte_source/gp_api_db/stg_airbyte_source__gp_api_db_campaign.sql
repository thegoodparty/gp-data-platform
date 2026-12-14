with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (
                `created_at`,
                `date_verified`,
                `free_texts_offer_redeemed_at`,
                `id`,
                `updated_at`,
                `user_id`
            ),
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`date_verified` as timestamp_ntz) as `date_verified`,
            cast(
                `free_texts_offer_redeemed_at` as timestamp_ntz
            ) as `free_texts_offer_redeemed_at`,
            cast(`id` as bigint) as `id`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`,
            cast(`user_id` as bigint) as `user_id`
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
