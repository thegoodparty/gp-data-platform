-- A table: about twenty models read it through the S3-named staging view, so a view
-- would
-- recompute the joins once per reader.
{{ config(materialized="table") }}

-- The BallotReady S3 candidacies file, rebuilt from the GraphQL API with the same
-- columns and
-- types, so stg_airbyte_source__ballotready_s3_candidacies_v3 can read it in place of
-- the file.
-- Strings the file carried as Ruby-hash text (parties, urls) are rendered the same
-- way, since
-- downstream parses them with regexes.
with
    candidacy as (select * from {{ ref("int__ballotready_candidacy") }}),

    person as (select * from {{ ref("int__ballotready_person") }}),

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

    party as (select * from {{ ref("int__ballotready_party") }}),

    position_geofence as (
        select * from {{ ref("stg_airflow_source__ballotready_position_geofence_raw") }}
    ),

    geofence_window as (
        select position_geofence.database_id as position_id, geofence.*
        from position_geofence
        lateral view explode(position_geofence.geofences) as geofence
    ),

    -- The geofence the position had on election day, which is what the file reported.
    geofence_on_election_day as (
        select
            candidacy.database_id as candidacy_id, geofence.database_id as geofence_id
        from candidacy
        inner join election on candidacy.election_database_id = election.database_id
        inner join
            geofence_window as geofence
            on candidacy.position_database_id = geofence.position_id
        where
            geofence.valid_from <= election.election_day
            and (geofence.valid_to is null or geofence.valid_to > election.election_day)
        qualify
            row_number() over (
                partition by candidacy.database_id
                order by geofence.valid_from desc, geofence.database_id
            )
            = 1
    ),

    -- First seen: the earliest S3 file date for ids the file carried, else our first
    -- landing.
    s3_first_seen as (
        select id as candidacy_id, first_seen
        from {{ ballotready_s3_first_seen("candidacies_v3", "candidacy_id") }}
    ),

    api_first_seen as (
        select requested_id as candidacy_id, min(loaded_at) as first_seen
        from {{ source("airflow_source", "ballotready_candidacy_raw") }}
        where payload is not null
        group by 1
    ),

    -- The newest landing per candidacy, which is what _airbyte_extracted_at meant on
    -- the file:
    -- when we last fetched the record. Downstream reads it as a recency anchor.
    api_last_landed as (
        select requested_id as candidacy_id, max(loaded_at) as last_landed
        from {{ source("airflow_source", "ballotready_candidacy_raw") }}
        where payload is not null
        group by 1
    )

-- Text columns the file never left null carry '' for an empty value, as the file did,
-- since
-- downstream compares against it.
select
    -- The file's raw-source columns. There is no Airbyte record behind an API
    -- candidacy.
    cast(null as string) as _airbyte_raw_id,
    api_last_landed.last_landed as _airbyte_extracted_at,
    '{"sync_id":null,"changes":[]}' as _airbyte_meta,
    cast(0 as bigint) as _airbyte_generation_id,
    cast(null as string) as _ab_source_file_url,
    cast(null as string) as _ab_source_file_last_modified,
    cast(candidacy.database_id as string) as br_id,
    cast(position.tier as string) as tier,
    -- Sorted by type, as the file listed them.
    {{
        ballotready_ruby_hash_list(
            "array_sort(person.urls, (a, b) -> case when a.type < b.type then -1 when a.type > b.type then 1 else 0 end)",
            ["type", "url"],
            {"url": "website"},
        )
    }}
    as urls,
    coalesce(
        get(filter(person.contacts, contact -> contact.email is not null), 0).email, ''
    ) as email,
    lower(position.level) as level,
    position.mtfcc,
    {{
        clean_phone_number(
            "get(filter(person.contacts, contact -> contact.phone is not null), 0).phone"
        )
    }}
    as phone,
    position.state,
    position.geo_id as br_geo_id,
    coalesce(person.suffix, '') as suffix,
    {{
        ballotready_ruby_hash_list(
            "party.parties", ["name", "shortName"], {"shortName": "short_name"}
        )
    }} as parties,
    cast(candidacy.race_database_id as string) as br_race_id,
    coalesce(person.nickname, '') as nickname,
    coalesce(
        get(filter(person.images, image -> image.type = 'default'), 0).url, ''
    ) as image_url,
    race.is_runoff,
    coalesce(person.last_name, '') as last_name,
    coalesce(person.first_name, '') as first_name,
    race.is_primary,
    cast(candidacy.election_database_id as string) as br_election_id,
    cast(geofence_on_election_day.geofence_id as string) as br_geofence_id,
    position.is_judicial,
    coalesce(person.middle_name, '') as middle_name,
    candidacy.position_database_id as br_position_id,
    cast(candidacy.database_id as string) as br_candidacy_id,
    candidacy.candidate_database_id as br_candidate_id,
    election.election_day,
    position.is_retention,
    race.is_unexpired,
    election.name as election_name,
    position.name as position_name,
    coalesce(position.sub_area_name, '') as sub_area_name,
    coalesce(position.sub_area_value, '') as sub_area_value,
    -- The API reports WON/LOST/RUNOFF; the file split a win by stage.
    case
        when candidacy.result = 'WON' and race.is_primary
        then 'PRIMARY_WIN'
        when candidacy.result = 'WON'
        then 'GENERAL_WIN'
        when candidacy.result = 'LOST'
        then 'LOSS'
        else candidacy.result
    end as election_result,
    race.seats as number_of_seats,
    candidacy.created_at as candidacy_created_at,
    date_format(
        candidacy.updated_at, 'yyyy-MM-dd HH:mm:ss.SSS'
    ) as candidacy_updated_at,
    -- The API has no not-exact flag on a geofence.
    cast(null as boolean) as geofence_is_not_exact,
    cast(
        position.normalized_position.databaseid as string
    ) as br_normalized_position_id,
    -- The API has no secondary sub-area.
    '' as sub_area_name_secondary,
    normalized_position.name as normalized_position_name,
    '' as sub_area_value_secondary,
    least(
        cast(s3_first_seen.first_seen as timestamp), api_first_seen.first_seen
    ) as first_seen_at
from candidacy
inner join person on candidacy.candidate_database_id = person.database_id
inner join race on candidacy.race_database_id = race.database_id
inner join position on candidacy.position_database_id = position.database_id
inner join election on candidacy.election_database_id = election.database_id
left join
    normalized_position
    on position.normalized_position.databaseid = normalized_position.database_id
left join party on candidacy.database_id = party.candidacy_id
left join
    geofence_on_election_day
    on candidacy.database_id = geofence_on_election_day.candidacy_id
left join s3_first_seen on candidacy.database_id = s3_first_seen.candidacy_id
left join api_first_seen on candidacy.database_id = api_first_seen.candidacy_id
left join api_last_landed on candidacy.database_id = api_last_landed.candidacy_id
