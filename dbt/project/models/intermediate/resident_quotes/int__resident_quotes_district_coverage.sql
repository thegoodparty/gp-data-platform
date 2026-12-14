-- One row per Pro Win district: how many quotes its map can show, and what the
-- out-of-band steps should do next. A district that a new Pro campaign brings
-- in starts at gloss_real_examples or generate_synthetic.
with
    districts as (
        select
            district_id,
            any_value(district_type) as district_type,
            any_value(district_name) as district_name,
            any_value(state) as state,
            sort_array(collect_set(campaign_id)) as campaign_ids
        from {{ ref("int__resident_quotes_pro_win_campaigns") }}
        where district_id is not null
        group by district_id
    ),

    quotes as (
        select
            district_id,
            count_if(not is_synthetic) as n_real_quotes,
            count_if(not is_synthetic and is_map_eligible) as n_real_map_eligible,
            count_if(is_synthetic) as n_synthetic_quotes,
            count_if(is_synthetic and is_map_eligible) as n_synthetic_map_eligible
        from {{ ref("int__resident_quotes_quotes") }}
        group by district_id
    ),

    seed_points as (
        select district_id, count(*) as n_seed_points
        from {{ ref("int__resident_quotes_points") }}
        where point_kind = 'synthetic'
        group by district_id
    ),

    public_comment_speakers as (
        select
            sd.district_id, count(distinct pc.lalvoterid) as n_public_comment_speakers
        from {{ ref("stg_resident_quotes__public_comment_speaker_districts") }} as sd
        inner join
            {{ ref("stg_resident_quotes__public_comments") }} as pc
            on pc.lalvoterid = sd.lalvoterid
        group by sd.district_id
    ),

    requests_311 as (
        select district_id, count(*) as n_311_requests
        from {{ ref("stg_resident_quotes__311_requests") }}
        group by district_id
    ),

    counted as (
        select
            d.district_id,
            d.district_type,
            d.district_name,
            d.state,
            d.campaign_ids,
            coalesce(q.n_real_quotes, 0) as n_real_quotes,
            coalesce(q.n_real_map_eligible, 0) as n_real_map_eligible,
            coalesce(q.n_synthetic_quotes, 0) as n_synthetic_quotes,
            coalesce(q.n_synthetic_map_eligible, 0) as n_synthetic_map_eligible,
            coalesce(pcs.n_public_comment_speakers, 0) as n_public_comment_speakers,
            coalesce(r.n_311_requests, 0) as n_311_requests,
            coalesce(sp.n_seed_points, 0) > 0 as has_voter_homes
        from districts as d
        left join quotes as q on q.district_id = d.district_id
        left join seed_points as sp on sp.district_id = d.district_id
        left join public_comment_speakers as pcs on pcs.district_id = d.district_id
        left join requests_311 as r on r.district_id = d.district_id
    )

select
    *,
    least(6, n_real_map_eligible + n_synthetic_map_eligible) as n_map_pins,
    case
        when not has_voter_homes
        then 'no_voter_homes'
        when n_map_pins >= 6
        then 'complete'
        when n_real_quotes = 0 and (n_public_comment_speakers > 0 or n_311_requests > 0)
        then 'gloss_real_examples'
        else 'generate_synthetic'
    end as next_step
from counted
