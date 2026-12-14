with
    source as (
        -- The mirror lands these as STRING or as narrower numbers. Cast back
        -- to the Airbyte types so the model's output does not change.
        select
            * except (
                `campaign_id`,
                `created_at`,
                `haystaq_count_ge50`,
                `haystaq_count_ge70`,
                `haystaq_pct_ge50`,
                `haystaq_pct_ge70`,
                `haystaq_total_active`,
                `id`,
                `order`,
                `updated_at`
            ),
            cast(`campaign_id` as bigint) as `campaign_id`,
            cast(`created_at` as timestamp_ntz) as `created_at`,
            cast(`haystaq_count_ge50` as bigint) as `haystaq_count_ge50`,
            cast(`haystaq_count_ge70` as bigint) as `haystaq_count_ge70`,
            cast(`haystaq_pct_ge50` as decimal(38, 10)) as `haystaq_pct_ge50`,
            cast(`haystaq_pct_ge70` as decimal(38, 10)) as `haystaq_pct_ge70`,
            cast(`haystaq_total_active` as bigint) as `haystaq_total_active`,
            cast(`id` as bigint) as `id`,
            cast(`order` as bigint) as `order`,
            cast(`updated_at` as timestamp_ntz) as `updated_at`
        from {{ source("gp_api", "race_opponent_standout_action") }}
    ),
    renamed as (
        select
            id,
            body,
            issue,
            {{ adapter.quote("order") }},
            title,
            run_id,
            campaign_id,
            sms_message,
            opponent_name,
            cast(`created_at` as timestamp) as `created_at`,
            cast(`updated_at` as timestamp) as `updated_at`
        from source
    )
select *
from renamed
