with

    {{ ballotready_api_unioned("race") }}

    renamed as (

        select
            _airbyte_raw_id,
            _airbyte_extracted_at,
            _airbyte_meta,
            _airbyte_generation_id,
            id,
            cast(seats as int) as seats,
            from_json(election, 'struct<databaseId:int,id:string>') as election,
            cast(isrecall as boolean) as is_recall,
            cast(isrunoff as boolean) as is_runoff,
            from_json(position, 'struct<databaseId:int,id:string>') as position,
            to_timestamp(createdat) as created_at,
            cast(isprimary as boolean) as is_primary,
            to_timestamp(updatedat) as updated_at,
            cast(databaseid as int) as database_id,
            cast(isdisabled as boolean) as is_disabled,
            cast(ispartisan as boolean) as is_partisan,
            from_json(
                candidacies, 'array<struct<databaseId:int,id:string>>'
            ) as candidacies,
            cast(isunexpired as boolean) as is_unexpired,
            from_json(
                filingperiods, 'array<struct<databaseId:int,id:string>>'
            ) as filing_periods

        from source

    ),

    -- BallotReady sometimes deletes a race and re-creates it for the same position,
    -- election and stage. The Airbyte stream is incremental, so it never sees the
    -- delete and both copies land here. Spot-checks against the API found the older
    -- copy deleted upstream almost every time, and the newest copy live. Flag all but
    -- one race per stage, keeping one that carries candidacies and then the newest,
    -- and never flag a race with candidacies, since candidacy and result data hang
    -- off it.
    with_candidacy_flag as (
        select *, coalesce(size(candidacies), 0) > 0 as has_candidacies from renamed
    ),

    ranked as (
        select
            *,
            row_number() over stage_group as stage_rank,
            first_value(database_id) over stage_group as kept_database_id
        from with_candidacy_flag
        window
            stage_group as (
                partition by
                    position.databaseid,
                    election.databaseid,
                    is_primary,
                    is_runoff,
                    is_recall,
                    is_unexpired
                order by has_candidacies desc, created_at desc, database_id desc
            )
    ),

    -- The latest complete weekly listing of every future race. The race
    -- stream only lists what changed plus a 240-day roster window, so a future race
    -- BallotReady deletes or re-creates under another election is never listed again.
    future_listing as (
        select database_id, listed_at
        from {{ ref("stg_airflow_source__ballotready_race_future_raw") }}
    ),

    listing_run as (select max(listed_at) as listed_at from future_listing),

    election_day as (
        select database_id, election_day
        from {{ ref("stg_airbyte_source__ballotready_api_election") }}
    )

select
    ranked.* except (has_candidacies, stage_rank, kept_database_id),
    ranked.stage_rank > 1 and not ranked.has_candidacies as is_superseded,
    -- The race kept in its place, for remapping a reference to a superseded race.
    case
        when ranked.stage_rank > 1 and not ranked.has_candidacies
        then ranked.kept_database_id
    end as superseded_by_database_id,
    -- A future race the latest complete weekly listing did not return: BallotReady
    -- deleted it or moved it to another election. Only judged when a listing exists,
    -- for races landed before that listing ran (a newer race may postdate it) and whose
    -- election is on or after its run date (the listing covers no earlier ones). Never
    -- set on a race with candidacies, as for is_superseded.
    coalesce(
        listing_run.listed_at is not null
        and future_listing.database_id is null
        and not ranked.has_candidacies
        and ranked._airbyte_extracted_at < listing_run.listed_at
        and election_day.election_day >= cast(listing_run.listed_at as date),
        false
    ) as is_missing_upstream
from ranked
cross join listing_run
left join future_listing on future_listing.database_id = ranked.database_id
left join election_day on election_day.database_id = ranked.election.databaseid
