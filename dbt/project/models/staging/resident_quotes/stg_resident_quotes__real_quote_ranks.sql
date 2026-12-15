-- The gloss run covers every quote except the ones the welcome build added, so
-- the welcome build only fills what the gloss run lacks.
with
    glosses as (
        select
            gloss_id as quote_id,
            include = 'yes' as is_included,
            tier,
            event_date,
            topic,
            split(user_ids, ';') as outreach_user_ids
        from {{ source("resident_quotes", "pro_users_example_glosses") }}
    ),

    welcome as (
        select
            quote_id,
            true as is_included,
            tier,
            event_date,
            topic,
            split(user_ids, ';') as outreach_user_ids
        from {{ source("resident_quotes", "welcome_resident_voices") }}
        where not is_synthetic
        qualify row_number() over (partition by quote_id order by tier, district_id) = 1
    )

select *
from glosses
union all
select w.*
from welcome as w
left anti join glosses as g on g.quote_id = w.quote_id
