{#-
    Shared landed-row normalization for the parked TechSpeed native Sheet
    models. Staging and invalid both read the raw landing row and the same
    checks, matching the legacy TechSpeed pair, so neither can drift.
-#}
{% macro techspeed_candidates_landed(source_relation, clean_states_relation) %}
    {% set allowed_states = get_us_states_list(
        include_US=true, include_territories=true
    ) %}
    {% set phone_regex = "(^|[^0-9])([+]?1[ .-]?)?[(]?[2-9][0-9]{2}[)]?[ .-][0-9]{3}[ .-][0-9]{4}([^0-9]|$)" %}
    {% set d10_regex = "^[+]?1?[2-9][0-9]{9}$" %}
    {% set label_columns = [
        "phone_source",
        "email_source",
        "ts_status",
        "ts_comment",
        "phone_type_select_1",
        "candidate_id_source",
        "candidate_id_tier",
        "office_type",
        "office_level",
        "office_name",
        "office_normalized",
        "district_name",
        "normalized_location",
        "county_municipality",
        "party",
        "election_result",
        "source_url",
        "website_url",
        "facebook_url",
        "linkedin_url",
        "twitter_handle",
        "instagram_handle",
    ] %}
    with
        source as (select * from {{ source_relation }}),

        clean_states as (select * from {{ clean_states_relation }}),

        landed as (
            select
                sha2(to_json(struct(*)), 256) as source_row_id,
                cast(`_gdrive_metadata`.id as string) as source_file_id,
                cast(`_gdrive_metadata`.version as string) as source_file_version,
                cast(`_gdrive_metadata`.mime_type as string) as source_mime_type,
                cast(`_gdrive_metadata`.parent_id as string) as source_parent_id,
                cast(`_file_metadata`.file_name as string) as source_file_name,
                cast(`_file_metadata`.file_path as string) as source_file_path,
                cast(
                    `_file_metadata`.file_modification_time as string
                ) as source_file_modified_at,
                cast(_rescued_data as string) as _rescued_data,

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
                cast(filing_deadline as string) as filing_deadline,
                cast(ballotready_race_id as string) as ballotready_race_id,
                cast(primary_election_date as string) as primary_election_date,
                cast(general_election_date as string) as general_election_date,
                cast(is_primary as string) as is_primary,
                cast(is_uncontested as string) as is_uncontested,
                cast(number_candidates as string) as number_candidates,
                cast(election_result as string) as election_result,
                cast(seats_available as string) as seats_available,
                cast(open_seat as string) as open_seat,
                cast(partisan as string) as partisan,
                cast(date_processed as string) as date_processed,
                cast(ts_status as string) as ts_status,
                cast(ts_comment as string) as ts_comment,
                cast(
                    ts_found_candidate_net_new as string
                ) as ts_found_candidate_net_new,
                cast(ts_found_race_net_new as string) as ts_found_race_net_new
            from source
        ),

        with_phone as (
            select
                *,
                case
                    when nullif(trim(phone), '') is null
                    then null
                    -- Managed Excel renders numeric phone cells in scientific
                    -- notation. Convert only exact integer values; otherwise keep
                    -- the raw text and reject the row rather than stripping
                    -- exponent digits.
                    when
                        regexp_like(trim(phone), '(?i)^[0-9]+(\\.[0-9]+)?e[+-]?[0-9]+$')
                    then
                        case
                            when
                                try_cast(trim(phone) as decimal(38, 20)) is not null
                                and try_cast(trim(phone) as decimal(38, 20)) = cast(
                                    cast(
                                        try_cast(
                                            trim(phone) as decimal(38, 20)
                                        ) as decimal(38, 0)
                                    ) as decimal(38, 20)
                                )
                            then
                                cast(
                                    cast(
                                        try_cast(
                                            trim(phone) as decimal(38, 20)
                                        ) as decimal(38, 0)
                                    ) as string
                                )
                        end
                    when regexp_like(trim(phone), '^[0-9()+ .-]+$')
                    then nullif(regexp_replace(trim(phone), '[^0-9]', ''), '')
                end as phone_normalized
            from landed
        ),

        normalized_state as (
            select *, trim(regexp_replace(state, '[^A-Za-z ]', '')) as state_normalized
            from with_phone
        ),

        with_state as (
            select
                src.*,
                coalesce(
                    cs.state_cleaned_postal_code, src.state_normalized
                ) as state_postal_code
            from normalized_state as src
            left join
                clean_states as cs
                on upper(src.state_normalized) = upper(trim(cs.state_raw))
        ),

        with_label_check as (
            select
                *,
                (
                    {% for column in label_columns %}
                        (
                            (
                                coalesce(
                                    regexp_like(
                                        cast({{ column }} as string),
                                        '{{ phone_regex }}'
                                    ),
                                    false
                                )
                                or coalesce(
                                    regexp_like(
                                        cast({{ column }} as string), '{{ d10_regex }}'
                                    ),
                                    false
                                )
                            )
                            and not coalesce(
                                regexp_like(
                                    cast({{ column }} as string), '^(?i)https?://'
                                ),
                                false
                            )
                        )
                        {{ "or" if not loop.last else "" }}
                    {% endfor %}
                ) as has_non_url_phone_label
            from with_state
        ),

        with_birth_date as (
            select
                *,
                {{ parse_techspeed_dob("date_of_birth_mmddyyyy") }} as birth_date_parsed
            from with_label_check
        ),

        with_checks as (
            select
                *,
                case
                    when
                        nullif(trim(first_name), '') is null
                        or nullif(trim(last_name), '') is null
                        or nullif(state_normalized, '') is null
                    then 'null_name_or_state'
                    when
                        state_postal_code not in (
                            {%- for allowed_state in allowed_states -%}
                                '{{ allowed_state }}'{% if not loop.last %}, {% endif %}
                            {%- endfor -%}
                        )
                    then 'unrecognized_state'
                    when
                        nullif(trim(phone), '') is not null and phone_normalized is null
                    then 'invalid_phone'
                    when has_non_url_phone_label
                    then 'phone_shaped_label'
                    when nullif(trim(_rescued_data), '') is not null
                    then 'rescued_data'
                end as invalid_reason
            from with_birth_date
        )

    select *
    from with_checks
{% endmacro %}
