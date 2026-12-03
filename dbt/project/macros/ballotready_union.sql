{#-
    The three BallotReady S3 exports, frozen and landed, unioned and deduped to one row per id.

    `UNION ALL BY NAME` is a syntax error on this warehouse (probed), and `dbt_utils.union_relations`
    cannot build the per-side metadata (the vintage comes from the file name on the frozen side and
    from `_ab_source_file_url` on the landed side). So both sides project one explicit ordered column
    list and a positional union is then safe.
-#}
{% macro ballotready_deduped(stream) %}
    {#- Airbyte wrote an empty CSV field as '', while COPY INTO reads it as NULL. These are the
        columns the frozen tables hold with no NULLs at all, measured per column, so the landed
        side coalesces them to '' and the union does not change what downstream sees. -#}
    {% set empty_as_blank = {
        "candidacies_v3": (
            "candidacy_created_at candidacy_id candidacy_updated_at candidate_id election_day election_id election_name election_result email first_name geo_id geofence_id geofence_is_not_exact id image_url is_judicial is_primary is_retention is_runoff is_unexpired last_name level middle_name mtfcc nickname normalized_position_id normalized_position_name number_of_seats parties phone position_id position_name race_id state sub_area_name sub_area_name_secondary sub_area_value sub_area_value_secondary suffix tier urls "
        ).split(),
        "office_holders_v3": (
            "appointed candidacy_id candidate_id contacts end_at first_name geo_id geofence_id id is_judicial is_off_cycle is_vacant last_name level middle_name mtfcc nickname normalized_position_id normalized_position_name number_of_seats office_holder_created_at office_holder_id office_holder_mailing_address_line_1 office_holder_mailing_address_line_2 office_holder_mailing_city office_holder_mailing_state office_holder_mailing_zip office_holder_updated_at office_title party_names position_id position_name start_at state sub_area_name sub_area_name_secondary sub_area_value sub_area_value_secondary suffix term_date_specificity tier urls "
        ).split(),
        "recruitment_v1": (
            "election_day election_id election_name eligibility_requirements employment_type filing_office_address filing_periods filing_phone_number filing_requirements frequency geo_id geofence_id has_blanket_primary has_majority_vote_primary id is_judicial is_primary is_retention is_runoff is_unexpired level mtfcc normalized_position_id normalized_position_name number_of_seats paperwork_instructions partisan_type position_description position_id position_name race_created_at race_id race_updated_at reference_year salary state sub_area_name sub_area_name_secondary sub_area_value sub_area_value_secondary tier "
        ).split(),
    }[stream] %}
    {% set cols = {
        "candidacies_v3": (
            "id tier urls email level mtfcc phone state geo_id suffix parties race_id nickname "
            "image_url is_runoff last_name first_name is_primary election_id geofence_id "
            "is_judicial middle_name position_id candidacy_id candidate_id election_day "
            "is_retention is_unexpired election_name position_name sub_area_name sub_area_value "
            "election_result number_of_seats candidacy_created_at candidacy_updated_at "
            "geofence_is_not_exact normalized_position_id sub_area_name_secondary "
            "normalized_position_name sub_area_value_secondary "
        ).split(),
        "office_holders_v3": (
            "id tier urls level mtfcc state end_at geo_id suffix bio_text contacts nickname "
            "start_at appointed image_url is_vacant last_name first_name geofence_id is_judicial "
            "middle_name party_names position_id candidacy_id candidate_id is_off_cycle "
            "office_title position_name sub_area_name sub_area_value number_of_seats "
            "office_holder_id graphql_person_id term_date_specificity normalized_position_id "
            "sub_area_name_secondary normalized_position_name office_holder_created_at "
            "office_holder_updated_at sub_area_value_secondary office_holder_mailing_zip "
            "office_holder_mailing_city office_holder_mailing_state "
            "office_holder_mailing_address_line_1 office_holder_mailing_address_line_2 "
        ).split(),
        "recruitment_v1": (
            "id tier level mtfcc state geo_id salary race_id frequency is_runoff is_primary "
            "election_id geofence_id is_judicial position_id election_day is_retention "
            "is_unexpired election_name partisan_type position_name sub_area_name filing_periods "
            "reference_year sub_area_value employment_type number_of_seats race_created_at "
            "race_updated_at filing_phone_number filing_requirements has_blanket_primary "
            "position_description filing_office_address normalized_position_id "
            "paperwork_instructions sub_area_name_secondary eligibility_requirements "
            "normalized_position_name sub_area_value_secondary has_majority_vote_primary "
        ).split(),
    }[stream] %}

    frozen as (
        select
            {% for c in cols %} {{ c }}, {% endfor %}
            cast(
                try_to_timestamp(
                    regexp_extract(
                        _ab_source_file_url, '([0-9]{4}_[0-9]{2}_[0-9]{2})', 1
                    ),
                    'yyyy_MM_dd'
                ) as date
            ) as _source_filename_date,
            cast(_ab_source_file_last_modified as timestamp) as _sort_ts,
            'frozen' as _source_layer,
            _ab_source_file_url,
            _ab_source_file_last_modified,
            _airbyte_extracted_at,
            _airbyte_raw_id,
            _airbyte_meta,
            _airbyte_generation_id
        from {{ source("airbyte_source", "ballotready_s3_" ~ stream) }}
    ),
    landed as (
        select
            {% for c in cols %}
                {% if c in empty_as_blank %} coalesce({{ c }}, '') as {{ c }},
                {% else %} {{ c }},
                {% endif %}
            {% endfor %}
            _source_filename_date,
            cast(_source_file_modified_at as timestamp) as _sort_ts,
            'landed' as _source_layer,
            regexp_extract(_source_file_path, '([^/]+)$', 1) as _ab_source_file_url,
            date_format(
                _source_file_modified_at, "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"
            ) as _ab_source_file_last_modified,
            _airbyte_extracted_at,
            cast(null as string) as _airbyte_raw_id,
            '{"sync_id":null,"changes":[]}' as _airbyte_meta,
            0 as _airbyte_generation_id
        from {{ source("ballotready", stream) }}
    ),
    unified as (
        select *
        from frozen
        union all
        select *
        from landed
    ),
    deduped as (
        select *
        from unified
        qualify
            row_number() over (
                partition by id
                order by
                    _source_filename_date desc,
                    _sort_ts desc,
                    _source_layer asc,
                    _airbyte_extracted_at desc
            )
            = 1
    ),
{%- endmacro %}  {#- The trailing comma above is for the caller, which appends its own CTE. -#}
