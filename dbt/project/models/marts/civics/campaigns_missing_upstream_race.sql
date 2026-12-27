-- Latest-version campaigns pinned to a race the race mart flags as missing
-- upstream, with a live future replacement for the same position and stage
-- where one exists. A campaign keeps the BallotReady race and election date
-- saved at onboarding, so a race BallotReady later drops or moves can leave
-- the saved date stale.
with
    races as (select * from {{ ref("m_election_api__race") }}),

    latest_campaigns as (
        select *
        from {{ ref("campaigns") }}
        where is_latest_version and ballotready_race_id is not null
    ),

    missing_upstream_campaigns as (
        select
            c.campaign_id,
            c.campaign_slug,
            c.organization_slug,
            c.user_id,
            c.user_email,
            c.campaign_office,
            c.campaign_state,
            c.is_active,
            c.is_pro,
            c.is_demo,
            c.election_date as campaign_election_date,
            c.ballotready_position_id,
            c.ballotready_race_id,
            r.br_hash_id as missing_race_br_hash_id,
            cast(r.election_date as date) as missing_race_election_date,
            r.position_id as missing_race_position_id,
            r.is_primary as missing_race_is_primary,
            r.is_runoff as missing_race_is_runoff
        from latest_campaigns as c
        inner join races as r on c.ballotready_race_id = r.br_database_id
        where r.is_missing_upstream
    ),

    live_replacements as (
        select
            position_id,
            is_primary,
            is_runoff,
            br_database_id as replacement_br_database_id,
            br_hash_id as replacement_br_hash_id,
            cast(election_date as date) as replacement_election_date,
            is_missing_upstream as replacement_is_missing_upstream
        from races
        where not is_missing_upstream and cast(election_date as date) >= current_date()
        qualify
            row_number() over (
                partition by position_id, is_primary, is_runoff
                order by election_date, br_database_id
            )
            = 1
    )

select
    c.campaign_id,
    c.campaign_slug,
    c.organization_slug,
    c.user_id,
    c.user_email,
    c.campaign_office,
    c.campaign_state,
    c.is_active,
    c.is_pro,
    c.is_demo,
    c.campaign_election_date,
    c.ballotready_position_id,
    c.ballotready_race_id,
    c.missing_race_br_hash_id,
    c.missing_race_election_date,
    c.missing_race_position_id,
    c.missing_race_is_primary,
    c.missing_race_is_runoff,
    r.replacement_br_database_id,
    r.replacement_br_hash_id,
    r.replacement_election_date,
    r.replacement_is_missing_upstream
from missing_upstream_campaigns as c
left join
    live_replacements as r
    on c.missing_race_position_id = r.position_id
    and c.missing_race_is_primary <=> r.is_primary
    and c.missing_race_is_runoff <=> r.is_runoff
