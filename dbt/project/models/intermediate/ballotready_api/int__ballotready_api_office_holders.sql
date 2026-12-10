-- A table: about twenty models read it through the S3-named staging view, so a view
-- would
-- recompute the joins once per reader.
{{ config(materialized="table") }}

-- The BallotReady S3 office-holder file, rebuilt from the GraphQL API with the same
-- columns and
-- types, so stg_airbyte_source__ballotready_s3_office_holders_v3 can read it in place
-- of the file.
with
    term as (
        select * from {{ ref("stg_airflow_source__ballotready_office_holder_raw") }}
    ),

    position as (
        select * from {{ ref("stg_airbyte_source__ballotready_api_position") }}
    ),

    normalized_position as (
        select * from {{ ref("int__ballotready_normalized_position") }}
    ),

    position_geofence as (
        select * from {{ ref("stg_airflow_source__ballotready_position_geofence_raw") }}
    ),

    election as (
        select * from {{ ref("stg_airbyte_source__ballotready_api_election") }}
    ),

    race as (
        select database_id, is_primary
        from {{ ref("stg_airbyte_source__ballotready_api_race_with_superseded") }}
    ),

    -- The API term carries no candidacy; the file linked a term to the one that won
    -- it, and
    -- that link is kept for every term the file carried, since Win's ICP gate reads it.
    -- A term's latest S3 delivery, so its link and position columns come from one file.
    latest_file_row as (
        select *
        from {{ ballotready_office_holders_file_deliveries() }}
        where try_cast(office_holder_id as int) is not null
        qualify
            row_number() over (
                partition by try_cast(office_holder_id as int)
                order by file_date desc nulls last
            )
            = 1
    ),

    file_candidacy as (
        select
            try_cast(office_holder_id as int) as office_holder_id,
            try_cast(candidacy_id as int) as candidacy_id
        from latest_file_row
        where try_cast(candidacy_id as int) is not null
    ),

    -- Candidacies before suppression, so a suppressed winning candidacy still links
    -- and the
    -- staging view's DSAR filter on br_candidacy_id drops the term, rather than the
    -- link
    -- silently falling to an older candidacy.
    unfiltered_candidacy as (
        select
            requested_id as database_id,
            cast(
                get_json_object(payload, '$.candidate.databaseId') as int
            ) as candidate_database_id,
            cast(
                get_json_object(payload, '$.position.databaseId') as int
            ) as position_database_id,
            cast(
                get_json_object(payload, '$.election.databaseId') as int
            ) as election_database_id,
            cast(
                get_json_object(payload, '$.race.databaseId') as int
            ) as race_database_id,
            get_json_object(payload, '$.result') as result
        from {{ source("airflow_source", "ballotready_candidacy_raw") }}
        where payload is not null
        qualify
            row_number() over (
                partition by requested_id order by loaded_at desc, dag_run_id desc
            )
            = 1
    ),

    -- For a term the file never carried: the person's latest won candidacy for the
    -- position
    -- on or before the term start, which reproduces the file's link for 171k of the
    -- 177k
    -- current terms both can link.
    won_candidacy as (
        select
            term.database_id as office_holder_id, candidacy.database_id as candidacy_id
        from term
        inner join
            unfiltered_candidacy as candidacy
            on term.person_database_id = candidacy.candidate_database_id
            and term.position_database_id = candidacy.position_database_id
        inner join election on candidacy.election_database_id = election.database_id
        -- The API's WON covers primaries too; a term is won in a general or a runoff.
        inner join race on candidacy.race_database_id = race.database_id
        where
            candidacy.result = 'WON'
            and not race.is_primary
            and election.election_day <= coalesce(term.start_at, current_date())
        qualify
            row_number() over (
                partition by term.database_id
                order by election.election_day desc, candidacy.database_id desc
            )
            = 1
    ),

    geofence_window as (
        select position_geofence.database_id as position_id, geofence.*
        from position_geofence
        lateral view explode(position_geofence.geofences) as geofence
    ),

    -- The position's geofence in force when the term started, which is what the file
    -- reported:
    -- 81% of terms agree, against 35% for today's geofence.
    term_geofence as (
        select term.database_id as office_holder_id, geofence.database_id as geofence_id
        from term
        inner join
            geofence_window as geofence
            on term.position_database_id = geofence.position_id
        where
            geofence.valid_from <= coalesce(term.start_at, current_date())
            and (
                geofence.valid_to is null
                or geofence.valid_to > coalesce(term.start_at, current_date())
            )
        qualify
            row_number() over (
                partition by term.database_id
                order by geofence.valid_from desc, geofence.database_id
            )
            = 1
    ),

    -- Position columns fall back to the term's own position, fetched inline, then the
    -- file's,
    -- for terms whose position the positions query no longer returns (126 positions);
    -- the tier
    -- also covers the backfill seed's tier-6 positions.
    file_position as (
        select
            try_cast(office_holder_id as int) as office_holder_id,
            try_cast(tier as int) as tier,
            nullif(position_name, '') as position_name,
            nullif(state, '') as state,
            nullif(level, '') as level,
            nullif(mtfcc, '') as mtfcc,
            nullif(geo_id, '') as geo_id,
            try_cast(is_judicial as boolean) as is_judicial,
            try_cast(number_of_seats as int) as number_of_seats,
            try_cast(normalized_position_id as int) as normalized_position_id,
            nullif(normalized_position_name, '') as normalized_position_name,
            sub_area_name,
            sub_area_value
        from latest_file_row
    ),

    -- First seen: the earliest S3 file date for ids the file carried, else our first
    -- landing.
    s3_first_seen as (
        select id as office_holder_id, first_seen
        from {{ ballotready_s3_first_seen("office_holders_v3", "office_holder_id") }}
    ),

    api_first_seen as (
        select requested_id as office_holder_id, min(loaded_at) as first_seen
        from {{ source("airflow_source", "ballotready_office_holder_raw") }}
        where payload is not null
        group by 1
    ),

    shaped as (
        select
            term.*,
            get(
                filter(term.addresses, address -> address.addressline1 is not null), 0
            ) as address,
            transform(
                term.contacts,
                contact -> named_struct(
                    'email', contact.email, 'phone', contact.phone, 'type', contact.type
                )
            ) as file_contacts,
            -- The file had a null url list rather than an empty one.
            case
                when size(term.urls) > 0
                then
                    transform(
                        term.urls, url -> named_struct('url', url.url, 'type', url.type)
                    )
            end as file_urls
        from term
    )

-- Text columns the file never left null carry '' for an empty value, as the file did;
-- the contact
-- and url columns it extracted stay null when absent, as there.
select
    -- The file's raw-source columns. There is no Airbyte record behind an API term.
    cast(null as timestamp) as _ab_source_file_last_modified,
    cast(null as string) as _ab_source_file_url,
    shaped.loaded_at as _airbyte_extracted_at,
    cast(0 as bigint) as _airbyte_generation_id,
    '{"sync_id":null,"changes":[]}' as _airbyte_meta,
    cast(null as string) as _airbyte_raw_id,
    shaped.is_appointed,
    cast(
        coalesce(file_candidacy.candidacy_id, won_candidacy.candidacy_id) as int
    ) as br_candidacy_id,
    shaped.person_database_id as br_candidate_id,
    shaped.file_contacts as contacts,
    shaped.end_at,
    coalesce(shaped.first_name, '') as first_name,
    coalesce(
        position.geo_id, shaped.position_geo_id, file_position.geo_id
    ) as br_geo_id,
    term_geofence.geofence_id as br_geofence_id,
    shaped.database_id as br_id,
    coalesce(
        position.is_judicial, shaped.position_is_judicial, file_position.is_judicial
    ) as is_judicial,
    shaped.is_off_cycle,
    shaped.is_vacant,
    coalesce(shaped.last_name, '') as last_name,
    lower(
        coalesce(position.level, shaped.position_level, file_position.level)
    ) as level,
    coalesce(shaped.middle_name, '') as middle_name,
    coalesce(position.mtfcc, shaped.position_mtfcc, file_position.mtfcc) as mtfcc,
    coalesce(shaped.nickname, '') as nickname,
    coalesce(
        position.normalized_position.databaseid,
        shaped.position_normalized_position_id,
        file_position.normalized_position_id
    ) as br_normalized_position_id,
    coalesce(
        normalized_position.name,
        shaped.position_normalized_position_name,
        file_position.normalized_position_name
    ) as normalized_position_name,
    coalesce(
        position.seats, shaped.position_seats, file_position.number_of_seats
    ) as number_of_seats,
    shaped.created_at as office_holder_created_at,
    shaped.database_id as br_office_holder_id,
    coalesce(shaped.address.addressline1, '') as office_holder_mailing_address_line_1,
    coalesce(shaped.address.addressline2, '') as office_holder_mailing_address_line_2,
    coalesce(shaped.address.city, '') as office_holder_mailing_city,
    coalesce(shaped.address.state, '') as office_holder_mailing_state,
    coalesce(shaped.address.zip, '') as office_holder_mailing_zip,
    shaped.updated_at as office_holder_updated_at,
    coalesce(shaped.office_title, '') as office_title,
    transform(shaped.parties, party -> party.name) as party_names,
    shaped.position_database_id as br_position_id,
    coalesce(
        position.name, shaped.position_name, file_position.position_name
    ) as position_name,
    shaped.start_at,
    coalesce(position.state, shaped.position_state, file_position.state) as state,
    coalesce(
        position.sub_area_name,
        shaped.position_sub_area_name,
        file_position.sub_area_name,
        ''
    ) as sub_area_name,
    -- The API has no secondary sub-area.
    '' as sub_area_name_secondary,
    coalesce(
        position.sub_area_value,
        shaped.position_sub_area_value,
        file_position.sub_area_value,
        ''
    ) as sub_area_value,
    '' as sub_area_value_secondary,
    coalesce(shaped.suffix, '') as suffix,
    shaped.specificity as term_date_specificity,
    case
        when position.tier between 1 and 5
        then position.tier
        when shaped.position_tier between 1 and 5
        then shaped.position_tier
        else file_position.tier
    end as br_position_tier,
    shaped.file_urls as urls,
    get(
        filter(shaped.file_contacts, c -> c.type = 'primary' and c.email is not null), 0
    ).email as email,
    get(
        filter(shaped.file_contacts, c -> c.type = 'office' and c.phone is not null), 0
    ).phone as office_phone,
    get(
        filter(shaped.file_contacts, c -> c.type = 'central' and c.phone is not null), 0
    ).phone as central_phone,
    coalesce(
        get(
            filter(
                shaped.file_contacts, c -> c.type = 'office' and c.phone is not null
            ),
            0
        ).phone,
        get(
            filter(
                shaped.file_contacts, c -> c.type = 'central' and c.phone is not null
            ),
            0
        ).phone,
        get(filter(shaped.file_contacts, c -> c.phone is not null), 0).phone
    ) as phone,
    get(
        filter(shaped.file_urls, u -> u.type = 'website' and u.url is not null), 0
    ).url as website_url,
    get(
        filter(shaped.file_urls, u -> u.type = 'linkedin' and u.url is not null), 0
    ).url as linkedin_url,
    get(
        filter(shaped.file_urls, u -> u.type = 'facebook' and u.url is not null), 0
    ).url as facebook_url,
    get(
        filter(shaped.file_urls, u -> u.type = 'twitter' and u.url is not null), 0
    ).url as twitter_url,
    least(
        cast(s3_first_seen.first_seen as timestamp), api_first_seen.first_seen
    ) as first_seen_at
from shaped
left join position on shaped.position_database_id = position.database_id
left join
    normalized_position
    on position.normalized_position.databaseid = normalized_position.database_id
left join file_candidacy on shaped.database_id = file_candidacy.office_holder_id
left join file_position on shaped.database_id = file_position.office_holder_id
left join won_candidacy on shaped.database_id = won_candidacy.office_holder_id
left join term_geofence on shaped.database_id = term_geofence.office_holder_id
left join s3_first_seen on shaped.database_id = s3_first_seen.office_holder_id
left join api_first_seen on shaped.database_id = api_first_seen.office_holder_id
-- Suppression here too, not only in the staging view: this table holds the term's
-- PII, and a
-- term is suppressed by its winning candidacy as well as its person.
where
    {{
        dsar_br_not_suppressed(
            "shaped.person_database_id",
            "coalesce(file_candidacy.candidacy_id, won_candidacy.candidacy_id)",
        )
    }}
