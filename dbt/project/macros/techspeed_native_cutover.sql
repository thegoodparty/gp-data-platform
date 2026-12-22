{#-
    The shared source for the TechSpeed candidate staging pair. With the cutover
    flag on, native Sheet rows from raw.techspeed.candidates are mapped onto the
    legacy Airbyte raw contract and unioned after the frozen Airbyte rows, so the
    existing accepted and invalid models apply the same validation, superseded
    race remap and DSAR suppression to both. With the flag off the CTE is the
    untouched Airbyte source.
-#}
{% macro techspeed_candidate_raw_columns() %}
    {{
        return(
            [
                "_airbyte_raw_id",
                "_airbyte_extracted_at",
                "_airbyte_meta",
                "_airbyte_generation_id",
                "city",
                "email",
                "party",
                "phone",
                "state",
                "partisan",
                "last_name",
                "open_seat",
                "ts_status",
                "first_name",
                "is_primary",
                "is_veteran",
                "population",
                "source_url",
                "ts_comment",
                "office_name",
                "office_type",
                "phone_clean",
                "postal_code",
                "website_url",
                "email_source",
                "facebook_url",
                "is_incumbent",
                "linkedin_url",
                "office_level",
                "phone_source",
                "district_name",
                "date_processed",
                "is_uncontested",
                "street_address",
                "twitter_handle",
                "election_result",
                "filing_deadline",
                "seats_available",
                "instagram_handle",
                "candidate_id_tier",
                "number_candidates",
                "office_normalized",
                "_ab_source_file_url",
                "ballotready_race_id",
                "candidate_id_source",
                "county_municipality",
                "normalized_location",
                "phone_type_select_1",
                "general_election_date",
                "primary_election_date",
                "ts_found_race_net_new",
                "date_of_birth_mmddyyyy",
                "date_of_birth_mm_dd_yyyy_",
                "ts_found_candidate_net_new",
                "_ab_source_file_last_modified",
                "Phone_Type__select_1__Cell__Work__Goverment__Unknown_",
            ]
        )
    }}
{% endmacro %}


{% macro techspeed_candidates_source() %}
    {%- set legacy_columns = techspeed_candidate_raw_columns() -%}
    {%- if not var("techspeed_native_cutover_enabled", false) -%}
        select *
        from
            {{
                source(
                    "archives",
                    "airbyte_source__techspeed_gdrive_candidates_archived_20261222",
                )
            }}
    {%- else -%}
        with
            legacy as (
                select
                    {% for column in legacy_columns %}
                        `{{ column }}`{% if not loop.last %},{% endif %}
                    {% endfor %}
                from
                    {{
                        source(
                            "archives",
                            "airbyte_source__techspeed_gdrive_candidates_archived_20261222",
                        )
                    }}
            ),

            -- Typed native cells land here in the legacy raw string shapes. The
            -- two columns the current Sheet no longer carries are null-filled so
            -- the union keeps one contract; phone is cast without a numeric
            -- round trip and ZIP and DOB stay as landed text.
            native_source as (
                select
                    cast(`_gdrive_metadata`.id as string) as _source_file_id,
                    cast(`_gdrive_metadata`.version as string) as _source_file_version,
                    cast(`_file_metadata`.file_name as string) as _source_file_name,
                    -- A missing modification time falls back to the delivery date
                    -- in the file name, never the run clock.
                    coalesce(
                        try_to_timestamp(
                            cast(`_file_metadata`.file_modification_time as string)
                        ),
                        try_to_timestamp(
                            regexp_extract(
                                cast(`_file_metadata`.file_name as string),
                                '^candidates_([0-9]{8})_',
                                1
                            ),
                            'yyyyMMdd'
                        )
                    ) as _source_extracted_at,
                    cast(candidate_id_source as string) as candidate_id_source,
                    cast(first_name as string) as first_name,
                    cast(last_name as string) as last_name,
                    cast(is_incumbent as string) as is_incumbent,
                    cast(party as string) as party,
                    cast(email as string) as email,
                    cast(email_source as string) as email_source,
                    cast(phone as string) as phone,
                    cast(phone_type_select_1 as string) as phone_type_select_1,
                    cast(phone_clean as string) as phone_clean,
                    cast(phone_source as string) as phone_source,
                    cast(candidate_id_tier as string) as candidate_id_tier,
                    cast(website_url as string) as website_url,
                    cast(linkedin_url as string) as linkedin_url,
                    cast(instagram_handle as string) as instagram_handle,
                    cast(twitter_handle as string) as twitter_handle,
                    cast(facebook_url as string) as facebook_url,
                    cast(source_url as string) as source_url,
                    cast(is_veteran as string) as is_veteran,
                    cast(date_of_birth_mmddyyyy as string) as date_of_birth_mmddyyyy,
                    cast(street_address as string) as street_address,
                    cast(city as string) as city,
                    cast(state as string) as state,
                    cast(postal_code as string) as postal_code,
                    cast(county_municipality as string) as county_municipality,
                    cast(district_name as string) as district_name,
                    cast(normalized_location as string) as normalized_location,
                    cast(population as string) as population,
                    cast(office_name as string) as office_name,
                    cast(office_normalized as string) as office_normalized,
                    cast(office_type as string) as office_type,
                    cast(office_level as string) as office_level,
                    date_format(
                        cast(filing_deadline as date), 'yyyy-MM-dd'
                    ) as filing_deadline,
                    -- Sheets expose integer race ids in decimal form. Strip only
                    -- the exact trailing .0 on a digit-only integer; every other
                    -- value, including sentinel text, passes through unchanged.
                    case
                        when cast(ballotready_race_id as string) rlike '^[0-9]+[.]0$'
                        then
                            regexp_replace(
                                cast(ballotready_race_id as string), '[.]0$', ''
                            )
                        else cast(ballotready_race_id as string)
                    end as ballotready_race_id,
                    cast(primary_election_date as string) as primary_election_date,
                    date_format(
                        cast(general_election_date as date), 'yyyy-MM-dd'
                    ) as general_election_date,
                    cast(is_primary as string) as is_primary,
                    cast(is_uncontested as string) as is_uncontested,
                    cast(number_candidates as string) as number_candidates,
                    cast(election_result as string) as election_result,
                    cast(seats_available as string) as seats_available,
                    cast(open_seat as string) as open_seat,
                    cast(partisan as string) as partisan,
                    date_format(
                        cast(date_processed as date), 'yyyy-MM-dd'
                    ) as date_processed,
                    cast(ts_status as string) as ts_status,
                    cast(ts_comment as string) as ts_comment,
                    cast(
                        ts_found_candidate_net_new as string
                    ) as ts_found_candidate_net_new,
                    cast(ts_found_race_net_new as string) as ts_found_race_net_new
                from {{ source("techspeed", "candidates") }}
            ),

            native_landed as (
                select
                    *,
                    concat(
                        'techspeed_to_goodparty/',
                        coalesce(
                            nullif(
                                regexp_extract(
                                    _source_file_name, '^candidates_([0-9]{8})_', 1
                                ),
                                ''
                            ),
                            date_format(_source_extracted_at, 'yyyyMMdd'),
                            'unknown'
                        ),
                        '/native/',
                        coalesce(
                            nullif(_source_file_name, ''),
                            nullif(_source_file_id, ''),
                            'unknown'
                        )
                    ) as `_ab_source_file_url`,
                    date_format(
                        _source_extracted_at, "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"
                    ) as `_ab_source_file_last_modified`,
                    cast(null as string) as `date_of_birth_mm_dd_yyyy_`,
                    cast(
                        null as string
                    ) as `Phone_Type__select_1__Cell__Work__Goverment__Unknown_`
                from native_source
            ),

            native_hashed as (
                select *, to_json(struct(*)) as _canonical_key from native_landed
            ),

            -- Exact duplicate rows keep their multiplicity through a
            -- deterministic ordinal over the canonical key.
            native_numbered as (
                select
                    *,
                    row_number() over (
                        partition by _canonical_key
                        order by _source_file_id, _source_file_version
                    ) as _duplicate_ordinal
                from native_hashed
            ),

            native as (
                select
                    sha2(
                        concat_ws(
                            '|',
                            'techspeed_native_v1',
                            _canonical_key,
                            cast(_duplicate_ordinal as string)
                        ),
                        256
                    ) as `_airbyte_raw_id`,
                    _source_extracted_at as `_airbyte_extracted_at`,
                    '{"sync_id":null,"changes":[]}' as `_airbyte_meta`,
                    cast(10 as bigint) as `_airbyte_generation_id`,
                    {% for column in legacy_columns if column not in ["_airbyte_raw_id", "_airbyte_extracted_at", "_airbyte_meta", "_airbyte_generation_id"] %}
                        `{{ column }}`{% if not loop.last %},{% endif %}
                    {% endfor %}
                from native_numbered
            )

        select *
        from legacy
        union all
        select *
        from native
    {%- endif -%}
{% endmacro %}
