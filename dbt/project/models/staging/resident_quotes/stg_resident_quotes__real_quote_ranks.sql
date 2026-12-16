-- Quality ratings for each real quote. Most come from pro_users_example_glosses.
-- About 150 quotes were added later for other districts and are rated only in
-- welcome_resident_voices, so that table fills the gap.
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
