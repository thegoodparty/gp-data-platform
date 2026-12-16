-- No quote is a reply to a message sent by staff or a test account, because
-- those replies are not from real residents of a real candidate's district.
with
    internal_user_ids as (
        select cast(u.user_id as string) as user_id
        from {{ ref("users") }} as u
        inner join
            {{ ref("int__civics_internal_persons") }} as ip
            on ip.gp_person_id = u.gp_person_id
    )

select q.quote_id
from {{ ref("gp_api_resident_quotes") }} as q
inner join
    {{ ref("stg_resident_quotes__real_quote_ranks") }} as r on r.quote_id = q.quote_id
inner join internal_user_ids as i on array_contains(r.outreach_user_ids, i.user_id)
where q.source in ('serve_poll', 'win_text_reply')
