{{ config(severity="warn", warn_if=">0") }}

-- Parity with the BallotReady S3 files while both still land: for each rebuilt file,
-- the share of
-- ids in the latest weekly file that the API rebuild also has, for candidacies and
-- races with an
-- election in the next year and for current office-holder terms. Under 97% returns a
-- row. The files
-- carry rows BallotReady has since unpublished (about 1.5% of upcoming races), so
-- this is a
-- coverage floor, not equality.
with
    -- Each stream's own latest file: the loader lands them in separate tasks, so they
    -- can differ.
    latest_file as (
        select stream, max(_source_filename_date) as file_date
        from
            (
                select 'candidacies' as stream, _source_filename_date
                from {{ source("ballotready", "candidacies_v3") }}
                union all
                select 'office_holders', _source_filename_date
                from {{ source("ballotready", "office_holders_v3") }}
                union all
                select 'recruitment', _source_filename_date
                from {{ source("ballotready", "recruitment_v1") }}
            ) as files
        group by stream
    ),

    coverage as (
        select
            'candidacies' as rebuilt,
            count(*) as in_file,
            count(api.br_candidacy_id) as in_api
        from {{ source("ballotready", "candidacies_v3") }} as file
        inner join latest_file on latest_file.stream = 'candidacies'
        left join
            {{ ref("int__ballotready_api_candidacies") }} as api
            on file.candidacy_id = api.br_candidacy_id
        where
            file._source_filename_date = latest_file.file_date
            and try_cast(file.election_day as date)
            between current_date() and current_date() + interval 365 days

        union all

        select 'office_holders', count(*), count(api.br_office_holder_id)
        from {{ source("ballotready", "office_holders_v3") }} as file
        inner join latest_file on latest_file.stream = 'office_holders'
        left join
            {{ ref("int__ballotready_api_office_holders") }} as api
            on try_cast(file.office_holder_id as int) = api.br_office_holder_id
        where
            file._source_filename_date = latest_file.file_date
            and (
                try_cast(file.end_at as date) is null
                or try_cast(file.end_at as date) >= current_date()
            )

        union all

        -- A race BallotReady deleted and re-created counts as covered through its
        -- kept copy.
        select 'recruitment', count(*), count(api.br_race_id)
        from {{ source("ballotready", "recruitment_v1") }} as file
        inner join latest_file on latest_file.stream = 'recruitment'
        left join
            {{ ref("stg_airbyte_source__ballotready_api_race_with_superseded") }}
            as race
            on try_cast(file.race_id as int) = race.database_id
        left join
            {{ ref("int__ballotready_api_recruitment") }} as api
            on cast(
                coalesce(
                    race.superseded_by_database_id,
                    race.database_id,
                    try_cast(file.race_id as int)
                ) as string
            )
            = api.br_race_id
        where
            file._source_filename_date = latest_file.file_date
            and try_cast(file.election_day as date)
            between current_date() and current_date() + interval 365 days
    )

-- A stream whose latest file yields no rows returns a row too, rather than passing
-- unchecked.
select rebuilt, in_file, in_api, round(in_api / nullif(in_file, 0), 4) as share
from coverage
where in_file = 0 or in_api < in_file * 0.97
