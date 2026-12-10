-- A table: about twenty models read it through the S3-named staging view, so a view
-- would
-- recompute the joins once per reader.
{{ config(materialized="table") }}

-- The BallotReady S3 recruitment file, rebuilt from the GraphQL API: one row per race
-- with its
-- position, election, filing periods and election frequency. Every column stays a
-- string, as the
-- file landed it, so stg_airbyte_source__ballotready_s3_recruitment_v1 can read it in
-- place.
with
    race as (
        select *
        from {{ ref("stg_airbyte_source__ballotready_api_race_with_superseded") }}
    ),

    position as (
        select * from {{ ref("stg_airbyte_source__ballotready_api_position") }}
    ),

    election as (
        select * from {{ ref("stg_airbyte_source__ballotready_api_election") }}
    ),

    normalized_position as (
        select * from {{ ref("int__ballotready_normalized_position") }}
    ),

    filing_period as (select * from {{ ref("int__ballotready_filing_period") }}),

    election_frequency as (
        select * from {{ ref("int__ballotready_position_election_frequency") }}
    ),

    position_geofence as (
        select * from {{ ref("stg_airflow_source__ballotready_position_geofence_raw") }}
    ),

    position_frequency as (
        select position.database_id as position_id, frequency.databaseid as frequency_id
        from position
        lateral view explode(position.election_frequencies) as frequency
    ),

    -- The frequency in force on election day, which matches the file for 99% of 2025+
    -- races.
    frequency_on_election_day as (
        select
            race.database_id as race_id,
            election_frequency.frequency,
            election_frequency.reference_year
        from race
        inner join election on race.election.databaseid = election.database_id
        inner join
            position_frequency
            on race.position.databaseid = position_frequency.position_id
        inner join
            election_frequency
            on position_frequency.frequency_id = election_frequency.database_id
        where
            cast(election_frequency.valid_from as date) <= election.election_day
            and (
                election_frequency.valid_to is null
                or cast(election_frequency.valid_to as date) > election.election_day
            )
        qualify
            row_number() over (
                partition by race.database_id
                order by election_frequency.valid_from desc
            )
            = 1
    ),

    race_filing_period_ids as (
        select race.database_id, period.databaseid as filing_period_id
        from race
        lateral view explode(race.filing_periods) as period
    ),

    race_filing_periods as (
        select
            race.database_id as race_id,
            {{
                ballotready_ruby_hash_list(
                    "array_sort(collect_list(named_struct('notes', filing_period.notes, 'end_on', cast(filing_period.end_on as string), 'start_on', cast(filing_period.start_on as string))), (a, b) -> case when a.start_on < b.start_on then -1 when a.start_on > b.start_on then 1 else 0 end)",
                    ["notes", "end_on", "start_on"],
                )
            }}
            as filing_periods
        from race_filing_period_ids as race
        inner join filing_period on race.filing_period_id = filing_period.database_id
        group by race.database_id
    ),

    geofence_window as (
        select position_geofence.database_id as position_id, geofence.*
        from position_geofence
        lateral view explode(position_geofence.geofences) as geofence
    ),

    geofence_on_election_day as (
        select race.database_id as race_id, geofence.database_id as geofence_id
        from race
        inner join election on race.election.databaseid = election.database_id
        inner join
            geofence_window as geofence
            on race.position.databaseid = geofence.position_id
        where
            geofence.valid_from <= election.election_day
            and (geofence.valid_to is null or geofence.valid_to > election.election_day)
        qualify
            row_number() over (
                partition by race.database_id
                order by geofence.valid_from desc, geofence.database_id
            )
            = 1
    ),

    s3_first_seen as (
        select id as race_id, first_seen
        from {{ ballotready_s3_first_seen("recruitment_v1", "race_id") }}
    ),

    api_first_seen as (
        select requested_id as race_id, min(loaded_at) as first_seen
        from {{ source("airflow_source", "ballotready_race_raw") }}
        where payload is not null
        group by 1
    )

-- Every column the file had is text and never null: an empty value is '', as the file
-- wrote it.
select
    -- The file's raw-source columns, so the S3-named view keeps the file's schema.
    cast(null as string) as _airbyte_raw_id,
    race._airbyte_extracted_at,
    '{"sync_id":null,"changes":[]}' as _airbyte_meta,
    cast(0 as bigint) as _airbyte_generation_id,
    cast(null as string) as _ab_source_file_url,
    cast(null as string) as _ab_source_file_last_modified,
    coalesce(cast(race.database_id as string), '') as br_id,
    coalesce(cast(position.tier as string), '') as tier,
    coalesce(lower(position.level), '') as level,
    coalesce(position.mtfcc, '') as mtfcc,
    coalesce(position.state, '') as state,
    coalesce(position.geo_id, '') as br_geo_id,
    coalesce(position.salary, '') as salary,
    coalesce(cast(race.database_id as string), '') as br_race_id,
    coalesce(to_json(frequency_on_election_day.frequency), '') as frequency,
    coalesce(lower(cast(race.is_runoff as string)), '') as is_runoff,
    coalesce(lower(cast(race.is_primary as string)), '') as is_primary,
    coalesce(cast(election.database_id as string), '') as br_election_id,
    coalesce(
        cast(geofence_on_election_day.geofence_id as string), ''
    ) as br_geofence_id,
    coalesce(lower(cast(position.is_judicial as string)), '') as is_judicial,
    coalesce(cast(position.database_id as string), '') as br_position_id,
    coalesce(cast(election.election_day as string), '') as election_day,
    coalesce(lower(cast(position.is_retention as string)), '') as is_retention,
    coalesce(lower(cast(race.is_unexpired as string)), '') as is_unexpired,
    coalesce(election.name, '') as election_name,
    coalesce(position.partisan_type, '') as partisan_type,
    coalesce(position.name, '') as position_name,
    coalesce(position.sub_area_name, '') as sub_area_name,
    coalesce(coalesce(race_filing_periods.filing_periods, '[]'), '') as filing_periods,
    coalesce(
        cast(frequency_on_election_day.reference_year as string), ''
    ) as reference_year,
    coalesce(position.sub_area_value, '') as sub_area_value,
    coalesce(position.employment_type, '') as employment_type,
    coalesce(cast(race.seats as string), '') as number_of_seats,
    coalesce(
        date_format(race.created_at, 'yyyy-MM-dd HH:mm:ss.SSS'), ''
    ) as race_created_at,
    coalesce(
        date_format(race.updated_at, 'yyyy-MM-dd HH:mm:ss.SSS'), ''
    ) as race_updated_at,
    coalesce(position.filing_phone, '') as filing_phone_number,
    coalesce(position.filing_requirements, '') as filing_requirements,
    -- The API has no blanket-primary flag.
    '' as has_blanket_primary,
    coalesce(position.description, '') as position_description,
    coalesce(position.filing_address, '') as filing_office_address,
    coalesce(
        cast(position.normalized_position.databaseid as string), ''
    ) as br_normalized_position_id,
    coalesce(position.paperwork_instructions, '') as paperwork_instructions,
    -- The API has no secondary sub-area.
    '' as sub_area_name_secondary,
    coalesce(position.eligibility_requirements, '') as eligibility_requirements,
    coalesce(normalized_position.name, '') as normalized_position_name,
    '' as sub_area_value_secondary,
    coalesce(
        lower(cast(position.has_majority_vote_primary as string)), ''
    ) as has_majority_vote_primary,
    -- Races the file never carried and the race landing predates (the Airbyte-era
    -- backlog) fall
    -- back to BallotReady's creation time.
    coalesce(
        least(cast(s3_first_seen.first_seen as timestamp), api_first_seen.first_seen),
        race.created_at
    ) as first_seen_at
from race
inner join position on race.position.databaseid = position.database_id
inner join election on race.election.databaseid = election.database_id
left join
    normalized_position
    on position.normalized_position.databaseid = normalized_position.database_id
left join
    frequency_on_election_day on race.database_id = frequency_on_election_day.race_id
left join race_filing_periods on race.database_id = race_filing_periods.race_id
left join
    geofence_on_election_day on race.database_id = geofence_on_election_day.race_id
left join s3_first_seen on race.database_id = s3_first_seen.race_id
left join api_first_seen on race.database_id = api_first_seen.race_id
-- The file carried races from 2024 on; earlier ones are history, not recruitment. It
-- kept
-- disabled races (55,324 of its 840,334 since 2025), so they stay here too.
where not race.is_superseded and election.election_day >= '2024-01-01'
