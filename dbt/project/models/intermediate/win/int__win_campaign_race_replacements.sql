-- Win campaigns with an upcoming election whose saved race BallotReady no longer
-- returns, each with the live race that replaced it, if one can be named. This
-- is the reviewed input to gp-api's race backfill, which moves each campaign to
-- its replacement race without the user doing anything.
--
-- A replacement is a race for the same position that BallotReady still returns,
-- with an election on or after today, and either:
-- * the same election day (BallotReady re-created the race under the same
-- date, sometimes relabelled, e.g. a primary re-created as a general); or
-- * the same stage (primary, runoff, recall, unexpired term) within 18
-- months (the election moved to a new date).
-- A same-day race beats a moved one; among moved ones the nearest day wins. A
-- tie at the best rank names no replacement (match_rule 'ambiguous'), and so
-- does a campaign with no candidate at all ('none'): the backfill skips both.
with
    races as (
        select
            race.database_id,
            race.id as br_hash_id,
            race.position.databaseid as position_database_id,
            race.is_primary,
            race.is_runoff,
            race.is_recall,
            race.is_unexpired,
            race.is_missing_upstream,
            election.election_day
        from
            {{ ref("stg_airbyte_source__ballotready_api_race_with_superseded") }}
            as race
        inner join
            {{ ref("stg_airbyte_source__ballotready_api_election") }} as election
            on race.election.databaseid = election.database_id
        where not race.is_superseded
    ),

    campaigns as (
        select
            id as campaign_id,
            user_id,
            organization_slug,
            get_json_object(details, '$.raceId') as saved_race_id,
            try_cast(
                get_json_object(details, '$.electionDate') as date
            ) as saved_election_date
        from {{ ref("stg_gp_api__campaign") }}
        where not coalesce(is_demo, false)
    ),

    affected as (
        select campaigns.*, races.*
        from campaigns
        inner join races on campaigns.saved_race_id = races.br_hash_id
        where
            races.is_missing_upstream
            and campaigns.saved_election_date >= current_date()
    ),

    candidates as (
        select
            affected.campaign_id,
            live.database_id as to_race_database_id,
            live.br_hash_id as to_race_id,
            live.election_day as to_election_day,
            case
                when live.election_day = affected.election_day
                then 'same_date'
                else 'same_stage_within_18_months'
            end as match_rule,
            -- Same day first, then the nearest moved date.
            case
                when live.election_day = affected.election_day then 0 else 1
            end as match_rank,
            abs(datediff(live.election_day, affected.election_day)) as days_apart
        from affected
        inner join
            races as live
            on affected.position_database_id = live.position_database_id
            and not live.is_missing_upstream
            and live.election_day >= current_date()
            and (
                live.election_day = affected.election_day
                or (
                    live.is_primary <=> affected.is_primary
                    and live.is_runoff <=> affected.is_runoff
                    and live.is_recall <=> affected.is_recall
                    and live.is_unexpired <=> affected.is_unexpired
                    and abs(datediff(live.election_day, affected.election_day)) <= 548
                )
            )
    ),

    ranked as (
        select
            *,
            rank() over (
                partition by campaign_id order by match_rank, days_apart
            ) as candidate_rank,
            count(*) over (partition by campaign_id, match_rank, days_apart) as tied
        from candidates
        qualify candidate_rank = 1
    ),

    best as (
        select
            campaign_id,
            case
                when max(tied) = 1 then max(to_race_database_id)
            end as to_race_database_id,
            case when max(tied) = 1 then max(to_race_id) end as to_race_id,
            case when max(tied) = 1 then max(to_election_day) end as to_election_day,
            case
                when max(tied) = 1 then max(match_rule) else 'ambiguous'
            end as match_rule,
            max(tied) as best_candidate_count
        from ranked
        group by campaign_id
    )

select
    affected.campaign_id,
    affected.user_id,
    affected.organization_slug,
    affected.position_database_id,
    affected.database_id as from_race_database_id,
    affected.saved_race_id as from_race_id,
    affected.election_day as from_election_day,
    affected.saved_election_date,
    best.to_race_database_id,
    best.to_race_id,
    best.to_election_day,
    coalesce(best.match_rule, 'none') as match_rule,
    coalesce(best.best_candidate_count, 0) as best_candidate_count
from affected
left join best on affected.campaign_id = best.campaign_id
