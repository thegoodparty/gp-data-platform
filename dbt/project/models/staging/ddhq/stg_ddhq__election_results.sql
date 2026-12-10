with
    source as ({{ ddhq_election_results_merged() }}),

    renamed as (
        select
            -- The CSV rows carry no key; a hash of the row and its file is
            -- stable across reloads and shared with the invalid-rows model.
            sha2(to_json(struct(*)), 256) as source_row_id,
            _file_metadata.file_name as source_file,
            _file_metadata.file_modification_time as source_file_modified_at,
            -- The delivery date in the file name, null for the master file. Unlike
            -- the modification time, it does not move when a file is redacted.
            to_date(
                try_to_timestamp(
                    regexp_extract(
                        _file_metadata.file_name, 'goodparty_ddhq_([0-9]{8})', 1
                    ),
                    'yyyyMMdd'
                )
            ) as source_file_date,
            first_delivered_date,
            cast(date as date) as election_date,
            votes,
            cast(try_cast(race_id as float) as int) as ddhq_race_id,
            candidate,
            {{ ref("parse_human_name") }} (candidate) as candidate_parsed_name,
            candidate_parsed_name.first as candidate_first_name,
            candidate_parsed_name.middle as candidate_middle_name,
            candidate_parsed_name.last as candidate_last_name,
            candidate_parsed_name.suffix as candidate_suffix,
            candidate_parsed_name.nickname as candidate_nickname,
            {{ cast_to_boolean("is_winner", ["y"], ["n"]) }} as is_winner,
            race_name,
            cast(cast(nullif(candidate_id, '') as float) as int) as candidate_id,
            election_type,
            cast(is_uncontested as boolean) as is_uncontested,
            candidate_party,
            cast(
                try_cast(number_of_seats_in_election as float) as int
            ) as number_of_seats_in_election,
            total_number_of_ballots_in_race
        from source
    ),

    clean_states as (select * from {{ ref("clean_states") }}),

    us_states as (select * from {{ ref("us_states") }}),

    -- Resolve state postal code from the 2-letter prefix of race_name.
    -- A source-level test confirms all race_names match ^[A-Z]{2} .
    with_state as (
        select
            r.*,
            split(r.race_name, ' ')[0] as state_prefix,
            cs.state_cleaned_postal_code as state_postal_code,
            us.state_name as state
        from renamed as r
        left join
            clean_states as cs
            on upper(split(r.race_name, ' ')[0]) = upper(trim(cs.state_raw))
        left join us_states as us on cs.state_cleaned_postal_code = us.state_postal_code
    ),

    with_derived_fields as (
        select
            * except (state_prefix),
            trim(
                substring(race_name, length(state_prefix) + 2)
            ) as official_office_name,
            {{ parse_ddhq_candidate_office("race_name") }} as candidate_office,
            {{ map_office_type("candidate_office") }} as office_type,
            {{ parse_ddhq_office_level("race_name") }} as office_level,
            coalesce(
                nullif(
                    regexp_extract(
                        race_name,
                        '(?i)(?:ward|district|seat|place|position|zone) ([^ ]+)$'
                    ),
                    ''
                ),
                nullif(regexp_extract(race_name, ' ([0-9]+)$'), ''),
                ''
            ) as district,
            lower(
                {{
                    derive_election_stage(
                        "lower(election_type) like '%primary%'",
                        "lower(election_type) like '%runoff%'",
                        "election_type",
                    )
                }}
            ) as election_stage,
            election_stage like '%special%' as is_special,
            {{ parse_party_affiliation("candidate_party") }} as party_affiliation
        from with_state
    ),

    invalid as (
        select source_row_id from {{ ref("stg_ddhq__election_results_invalid") }}
    )

select *
from with_derived_fields
where
    source_row_id
    not in (select source_row_id from invalid where source_row_id is not null)
    and {{ dsar_not_suppressed("candidate_id", "ddhq_candidate_id") }}
