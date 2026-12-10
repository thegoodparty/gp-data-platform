-- Kept under its S3 name so its readers, and research's queries, are unchanged now
-- that the
-- BallotReady S3 files have stopped: it reads the same columns rebuilt from the
-- GraphQL API.
-- A candidacy the API never landed keeps its last file row, as history the rebuild
-- cannot
-- replace (about 5k, most since deleted upstream); the file stays readable at its
-- sources.
-- A table: the file side re-dedups every S3 delivery, and about twenty models and
-- their tests
-- read this, so a view would repeat that work once per reader.
{{ config(materialized="table") }}

with

    {{ ballotready_deduped("candidacies_v3") }}

    renamed as (

        select
            _airbyte_raw_id,
            _airbyte_extracted_at,
            _airbyte_meta,
            _airbyte_generation_id,
            id as br_id,
            tier,
            urls,
            email,
            level,
            mtfcc,
            {{ clean_phone_number("phone") }} as phone,
            state,
            geo_id as br_geo_id,
            suffix,
            parties,
            race_id as br_race_id,
            nickname,
            image_url,
            is_runoff = 'true' as is_runoff,
            last_name,
            first_name,
            is_primary = 'true' as is_primary,
            election_id as br_election_id,
            geofence_id as br_geofence_id,
            {{ cast_to_boolean("is_judicial") }} as is_judicial,
            middle_name,
            cast(position_id as int) as br_position_id,
            candidacy_id as br_candidacy_id,
            cast(candidate_id as int) as br_candidate_id,
            case
                when cast(election_day as date) >= '2050-01-01'
                then null
                else cast(election_day as date)
            end as election_day,
            {{ cast_to_boolean("is_retention") }} as is_retention,
            {{ cast_to_boolean("is_unexpired") }} as is_unexpired,
            election_name,
            position_name,
            sub_area_name,
            sub_area_value,
            nullif(election_result, '') as election_result,
            cast(number_of_seats as int) as number_of_seats,
            _ab_source_file_url,
            cast(candidacy_created_at as timestamp) as candidacy_created_at,
            candidacy_updated_at,
            {{ cast_to_boolean("geofence_is_not_exact") }} as geofence_is_not_exact,
            normalized_position_id as br_normalized_position_id,
            sub_area_name_secondary,
            normalized_position_name,
            sub_area_value_secondary,
            _ab_source_file_last_modified

        from deduped

    ),

    api as (select * from {{ ref("int__ballotready_api_candidacies") }}),

    -- first_seen_at as the API rows compute it: the earliest file that carried the
    -- candidacy.
    file_first_seen as (
        select id as br_candidacy_id, first_seen
        from {{ ballotready_s3_first_seen("candidacies_v3", "candidacy_id") }}
    ),

    file_only as (
        select renamed.*, cast(file_first_seen.first_seen as timestamp) as first_seen_at
        from renamed
        left join
            file_first_seen
            on try_cast(renamed.br_candidacy_id as bigint)
            = file_first_seen.br_candidacy_id
        left anti join api on renamed.br_candidacy_id = api.br_candidacy_id
    )

    {#- Explicit column list: UNION ALL BY NAME is rejected on this warehouse. -#}
    {% set columns %}
    _airbyte_raw_id,
    _airbyte_extracted_at,
    _airbyte_meta,
    _airbyte_generation_id,
    br_id,
    tier,
    urls,
    email,
    level,
    mtfcc,
    phone,
    state,
    br_geo_id,
    suffix,
    parties,
    br_race_id,
    nickname,
    image_url,
    is_runoff,
    last_name,
    first_name,
    is_primary,
    br_election_id,
    br_geofence_id,
    is_judicial,
    middle_name,
    br_position_id,
    br_candidacy_id,
    br_candidate_id,
    election_day,
    is_retention,
    is_unexpired,
    election_name,
    position_name,
    sub_area_name,
    sub_area_value,
    election_result,
    number_of_seats,
    _ab_source_file_url,
    candidacy_created_at,
    candidacy_updated_at,
    geofence_is_not_exact,
    br_normalized_position_id,
    sub_area_name_secondary,
    normalized_position_name,
    sub_area_value_secondary,
    _ab_source_file_last_modified,
    first_seen_at
    {% endset %}

select *
from
    (
        select {{ columns }}
        from api
        union all
        select {{ columns }}
        from file_only
    ) as combined
-- On both branches: the register is the DSAR control for these rows, and for office
-- holders
-- this is the only place a term's suppressed winning candidacy is enforced.
where {{ dsar_br_not_suppressed("br_candidate_id", "br_candidacy_id") }}
