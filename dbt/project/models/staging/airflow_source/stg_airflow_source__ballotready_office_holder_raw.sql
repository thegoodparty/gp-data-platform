-- The latest complete office-holder listing. extract_ballotready re-lists every term
-- weekly and
-- lands a marker (requested_id 0, null payload) only once the listing finishes and
-- passes its
-- shrink guard, so the terms sharing that marker's extracted_at are the whole current
-- set and a
-- term missing from them was removed upstream. Until a first listing completes,
-- nothing.
with
    raw as (
        select * from {{ source("airflow_source", "ballotready_office_holder_raw") }}
    ),

    last_complete as (
        select max(extracted_at) as extracted_at
        from raw
        where requested_id = 0 and payload is null
    ),

    listing as (
        select raw.*
        from raw
        inner join last_complete on raw.extracted_at = last_complete.extracted_at
        where raw.payload is not null
        qualify
            row_number() over (
                partition by raw.requested_id
                order by raw.loaded_at desc, raw.dag_run_id desc
            )
            = 1
    )

select
    requested_id,
    loaded_at,
    extracted_at,
    cast(get_json_object(payload, '$.databaseId') as int) as database_id,
    get_json_object(payload, '$.id') as id,
    cast(get_json_object(payload, '$.person.databaseId') as int) as person_database_id,
    get_json_object(payload, '$.person.firstName') as first_name,
    get_json_object(payload, '$.person.lastName') as last_name,
    get_json_object(payload, '$.person.middleName') as middle_name,
    get_json_object(payload, '$.person.nickname') as nickname,
    get_json_object(payload, '$.person.suffix') as suffix,
    cast(
        get_json_object(payload, '$.position.databaseId') as int
    ) as position_database_id,
    -- The position as the term carries it, for positions the positions query no
    -- longer returns.
    get_json_object(payload, '$.position.name') as position_name,
    get_json_object(payload, '$.position.state') as position_state,
    get_json_object(payload, '$.position.level') as position_level,
    cast(get_json_object(payload, '$.position.tier') as int) as position_tier,
    get_json_object(payload, '$.position.mtfcc') as position_mtfcc,
    get_json_object(payload, '$.position.geoId') as position_geo_id,
    cast(
        get_json_object(payload, '$.position.judicial') as boolean
    ) as position_is_judicial,
    cast(get_json_object(payload, '$.position.seats') as int) as position_seats,
    cast(
        get_json_object(payload, '$.position.normalizedPosition.databaseId') as int
    ) as position_normalized_position_id,
    get_json_object(
        payload, '$.position.normalizedPosition.name'
    ) as position_normalized_position_name,
    get_json_object(payload, '$.position.subAreaName') as position_sub_area_name,
    get_json_object(payload, '$.position.subAreaValue') as position_sub_area_value,
    cast(get_json_object(payload, '$.startAt') as date) as start_at,
    cast(get_json_object(payload, '$.endAt') as date) as end_at,
    lower(get_json_object(payload, '$.specificity')) as specificity,
    cast(get_json_object(payload, '$.isAppointed') as boolean) as is_appointed,
    cast(get_json_object(payload, '$.isCurrent') as boolean) as is_current,
    cast(get_json_object(payload, '$.isOffCycle') as boolean) as is_off_cycle,
    cast(get_json_object(payload, '$.isVacant') as boolean) as is_vacant,
    get_json_object(payload, '$.officeTitle') as office_title,
    cast(
        get_json_object(payload, '$.totalYearsInOffice') as int
    ) as total_years_in_office,
    {{ br_json_array("$.parties", "struct<name:string,shortName:string>") }} as parties,
    {{
        br_json_array(
            "$.contacts", "struct<email:string,fax:string,phone:string,type:string>"
        )
    }} as contacts,
    {{
        br_json_array(
            "$.addresses",
            "struct<addressLine1:string,addressLine2:string,city:string,state:string,type:string,zip:string>",
        )
    }}
    as addresses,
    {{ br_json_array("$.urls", "struct<type:string,url:string>") }} as urls,
    cast(get_json_object(payload, '$.createdAt') as timestamp) as created_at,
    cast(get_json_object(payload, '$.updatedAt') as timestamp) as updated_at
from listing
-- Office-holder rows carry a person's name and contacts, so suppression applies at
-- the landing.
where
    {{
        dsar_not_suppressed(
            "cast(get_json_object(payload, '$.person.databaseId') as int)",
            "br_person_id",
        )
    }}
