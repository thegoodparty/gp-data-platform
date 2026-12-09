{{ config(severity="warn", warn_if=">0") }}

-- Column agreement with the BallotReady S3 files while both still land. For each key
-- column of a
-- rebuilt file, the share of ids in both the latest weekly file and the API rebuild
-- whose value
-- agrees; under 95% returns a row. BallotReady edits records without notice and the
-- file is a weekly
-- snapshot, so some disagreement is the API being newer: this flags a mapping that
-- has drifted,
-- not each edit. File blanks are read as null, as the rebuild writes them where the
-- file had nulls.
with
    -- Each stream's own latest file: the loader lands them in separate tasks, so they
    -- can differ.
    latest_file as (
        select stream, max(_source_filename_date) as file_date
        from
            (
                select 'candidacies' as stream, _source_filename_date
                from {{ source("ballotready", "candidacies_v3") }}
                union all
                select 'office_holders', _source_filename_date
                from {{ source("ballotready", "office_holders_v3") }}
                union all
                select 'recruitment', _source_filename_date
                from {{ source("ballotready", "recruitment_v1") }}
            ) as files
        group by stream
    ),

    candidacies as (
        select
            nullif(file.candidate_id, '')
            <=> cast(api.br_candidate_id as string) as candidate,
            nullif(file.race_id, '') <=> api.br_race_id as race,
            nullif(file.position_id, '')
            <=> cast(api.br_position_id as string) as position,
            try_cast(file.election_day as date) <=> api.election_day as election_day,
            nullif(file.first_name, '') <=> nullif(api.first_name, '') as first_name,
            nullif(file.last_name, '') <=> nullif(api.last_name, '') as last_name,
            -- Only where the file has a result: the API can report one the file has
            -- not caught up to.
            case
                when nullif(file.election_result, '') is not null
                then file.election_result <=> api.election_result
            end as election_result
        from {{ source("ballotready", "candidacies_v3") }} as file
        inner join latest_file on latest_file.stream = 'candidacies'
        inner join
            {{ ref("int__ballotready_api_candidacies") }} as api
            on file.candidacy_id = api.br_candidacy_id
        where
            file._source_filename_date = latest_file.file_date
            and try_cast(file.election_day as date)
            >= current_date() - interval 365 days
    ),

    office_holders as (
        select
            try_cast(file.position_id as int) <=> api.br_position_id as position,
            try_cast(file.candidate_id as int) <=> api.br_candidate_id as person,
            try_cast(file.start_at as date) <=> api.start_at as start_at,
            try_cast(file.end_at as date) <=> api.end_at as end_at,
            lower(file.is_vacant) <=> lower(cast(api.is_vacant as string)) as is_vacant
        from {{ source("ballotready", "office_holders_v3") }} as file
        inner join latest_file on latest_file.stream = 'office_holders'
        inner join
            {{ ref("int__ballotready_api_office_holders") }} as api
            on try_cast(file.office_holder_id as int) = api.br_office_holder_id
        where file._source_filename_date = latest_file.file_date
    ),

    recruitment as (
        select
            nullif(file.position_id, '') <=> nullif(api.br_position_id, '') as position,
            nullif(file.election_day, '')
            <=> nullif(api.election_day, '') as election_day,
            nullif(file.number_of_seats, '')
            <=> nullif(api.number_of_seats, '') as number_of_seats,
            nullif(file.frequency, '') <=> nullif(api.frequency, '') as frequency
        from {{ source("ballotready", "recruitment_v1") }} as file
        inner join latest_file on latest_file.stream = 'recruitment'
        inner join
            {{ ref("int__ballotready_api_recruitment") }} as api
            on file.race_id = api.br_race_id
        where
            file._source_filename_date = latest_file.file_date
            and try_cast(file.election_day as date)
            >= current_date() - interval 365 days
    ),

    agreement as (
        {% set checks = {
            "candidacies": [
                "candidate",
                "race",
                "position",
                "election_day",
                "first_name",
                "last_name",
                "election_result",
            ],
            "office_holders": [
                "position",
                "person",
                "start_at",
                "end_at",
                "is_vacant",
            ],
            "recruitment": [
                "position",
                "election_day",
                "number_of_seats",
                "frequency",
            ],
        } %}
        {% for rebuilt, columns in checks.items() %}
            {% for column in columns %}
                select
                    '{{ rebuilt }}' as rebuilt,
                    '{{ column }}' as column_name,
                    count({{ column }}) as compared,
                    count_if({{ column }}) as agreeing
                from {{ rebuilt }}
                {% if not loop.last %}
                    union all
                {% endif %}
            {% endfor %}
            {% if not loop.last %}
                union all
            {% endif %}
        {% endfor %}
    )

-- A column with nothing matched to compare returns a row too, rather than passing
-- unchecked;
-- election_result is the exception, as it is compared only where the file has a result.
select
    rebuilt,
    column_name,
    compared,
    agreeing,
    round(agreeing / nullif(compared, 0), 4) as share
from agreement
where (compared = 0 and column_name <> 'election_result') or agreeing < compared * 0.95
