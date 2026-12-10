-- Kept under its S3 name so its readers, and research's queries, are unchanged now
-- that the
-- BallotReady S3 files have stopped: it reads the same columns rebuilt from the
-- GraphQL API.
-- A term the API does not list keeps its last file row: the officeHolders query omits
-- some terms
-- that still exist (2,458 of the file's 571,676, 105 of them referenced by TechSpeed).
-- A table, as the file side re-dedups every S3 delivery for each of its readers
-- otherwise.
{{ config(materialized="table") }}

with

    {{ ballotready_deduped("office_holders_v3") }}

    renamed as (
        select
            cast(
                {{ adapter.quote("_ab_source_file_last_modified") }} as timestamp
            ) as _ab_source_file_last_modified,
            {{ adapter.quote("_ab_source_file_url") }},
            cast(
                {{ adapter.quote("_airbyte_extracted_at") }} as timestamp
            ) as _airbyte_extracted_at,
            {{ adapter.quote("_airbyte_generation_id") }},
            {{ adapter.quote("_airbyte_meta") }},
            {{ adapter.quote("_airbyte_raw_id") }},
            cast({{ adapter.quote("appointed") }} as boolean) as is_appointed,
            try_cast({{ adapter.quote("candidacy_id") }} as int) as br_candidacy_id,
            try_cast({{ adapter.quote("candidate_id") }} as int) as br_candidate_id,
            from_json(
                regexp_replace(
                    replace(
                        replace({{ adapter.quote("contacts") }}, '=>nil,', '=>null,'),
                        '=>nil}',
                        '=>null}'
                    ),
                    '=>',
                    ':'
                ),
                'ARRAY<STRUCT<email: STRING, phone: STRING, type: STRING>>'
            ) as contacts,
            try_cast({{ adapter.quote("end_at") }} as date) as end_at,
            {{ adapter.quote("first_name") }},
            {{ adapter.quote("geo_id") }} as br_geo_id,
            try_cast({{ adapter.quote("geofence_id") }} as int) as br_geofence_id,
            cast({{ adapter.quote("id") }} as int) as br_id,
            cast({{ adapter.quote("is_judicial") }} as boolean) as is_judicial,
            cast({{ adapter.quote("is_off_cycle") }} as boolean) as is_off_cycle,
            cast({{ adapter.quote("is_vacant") }} as boolean) as is_vacant,
            {{ adapter.quote("last_name") }},
            {{ adapter.quote("level") }},
            {{ adapter.quote("middle_name") }},
            {{ adapter.quote("mtfcc") }},
            {{ adapter.quote("nickname") }},
            try_cast(
                {{ adapter.quote("normalized_position_id") }} as int
            ) as br_normalized_position_id,
            {{ adapter.quote("normalized_position_name") }},
            try_cast({{ adapter.quote("number_of_seats") }} as int) as number_of_seats,
            cast(
                {{ adapter.quote("office_holder_created_at") }} as timestamp
            ) as office_holder_created_at,
            try_cast(
                {{ adapter.quote("office_holder_id") }} as int
            ) as br_office_holder_id,
            {{ adapter.quote("office_holder_mailing_address_line_1") }},
            {{ adapter.quote("office_holder_mailing_address_line_2") }},
            {{ adapter.quote("office_holder_mailing_city") }},
            {{ adapter.quote("office_holder_mailing_state") }},
            {{ adapter.quote("office_holder_mailing_zip") }},
            cast(
                {{ adapter.quote("office_holder_updated_at") }} as timestamp
            ) as office_holder_updated_at,
            {{ adapter.quote("office_title") }},
            from_json(
                regexp_replace({{ adapter.quote("party_names") }}, '=>', ':'),
                'ARRAY<STRING>'
            ) as party_names,
            try_cast({{ adapter.quote("position_id") }} as int) as br_position_id,
            {{ adapter.quote("position_name") }},
            try_cast({{ adapter.quote("start_at") }} as date) as start_at,
            {{ adapter.quote("state") }},
            {{ adapter.quote("sub_area_name") }},
            {{ adapter.quote("sub_area_name_secondary") }},
            {{ adapter.quote("sub_area_value") }},
            {{ adapter.quote("sub_area_value_secondary") }},
            {{ adapter.quote("suffix") }},
            {{ adapter.quote("term_date_specificity") }},
            try_cast({{ adapter.quote("tier") }} as int) as br_position_tier,
            from_json(
                regexp_replace({{ adapter.quote("urls") }}, '=>', ':'),
                'ARRAY<STRUCT<url: STRING, type: STRING>>'
            ) as urls
        from deduped
    ),
    flattened_contacts_and_urls as (
        select
            renamed.*,
            get(
                filter(contacts, x -> x.type = 'primary' and x.email is not null), 0
            ).email as email,
            get(
                filter(contacts, x -> x.type = 'office' and x.phone is not null), 0
            ).phone as office_phone,
            get(
                filter(contacts, x -> x.type = 'central' and x.phone is not null), 0
            ).phone as central_phone,
            coalesce(
                get(
                    filter(contacts, x -> x.type = 'office' and x.phone is not null), 0
                ).phone,
                get(
                    filter(contacts, x -> x.type = 'central' and x.phone is not null), 0
                ).phone,
                get(filter(contacts, x -> x.phone is not null), 0).phone
            ) as phone,
            get(
                filter(urls, x -> x.type = 'website' and x.url is not null), 0
            ).url as website_url,
            get(
                filter(urls, x -> x.type = 'linkedin' and x.url is not null), 0
            ).url as linkedin_url,
            get(
                filter(urls, x -> x.type = 'facebook' and x.url is not null), 0
            ).url as facebook_url,
            get(
                filter(urls, x -> x.type = 'twitter' and x.url is not null), 0
            ).url as twitter_url
        from renamed
    ),

    api as (select * from {{ ref("int__ballotready_api_office_holders") }}),

    file_first_seen as (
        select id as br_office_holder_id, first_seen
        from {{ ballotready_s3_first_seen("office_holders_v3", "office_holder_id") }}
    ),

    file_only as (
        select
            flattened_contacts_and_urls.*,
            cast(file_first_seen.first_seen as timestamp) as first_seen_at
        from flattened_contacts_and_urls
        left join
            file_first_seen
            on flattened_contacts_and_urls.br_office_holder_id
            = file_first_seen.br_office_holder_id
        left anti join
            api
            on flattened_contacts_and_urls.br_office_holder_id = api.br_office_holder_id
    )

    {#- Explicit column list: UNION ALL BY NAME is rejected on this warehouse. -#}
    {% set columns %}
    _ab_source_file_last_modified,
    _ab_source_file_url,
    _airbyte_extracted_at,
    _airbyte_generation_id,
    _airbyte_meta,
    _airbyte_raw_id,
    is_appointed,
    br_candidacy_id,
    br_candidate_id,
    contacts,
    end_at,
    first_name,
    br_geo_id,
    br_geofence_id,
    br_id,
    is_judicial,
    is_off_cycle,
    is_vacant,
    last_name,
    level,
    middle_name,
    mtfcc,
    nickname,
    br_normalized_position_id,
    normalized_position_name,
    number_of_seats,
    office_holder_created_at,
    br_office_holder_id,
    office_holder_mailing_address_line_1,
    office_holder_mailing_address_line_2,
    office_holder_mailing_city,
    office_holder_mailing_state,
    office_holder_mailing_zip,
    office_holder_updated_at,
    office_title,
    party_names,
    br_position_id,
    position_name,
    start_at,
    state,
    sub_area_name,
    sub_area_name_secondary,
    sub_area_value,
    sub_area_value_secondary,
    suffix,
    term_date_specificity,
    br_position_tier,
    urls,
    email,
    office_phone,
    central_phone,
    phone,
    website_url,
    linkedin_url,
    facebook_url,
    twitter_url,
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
