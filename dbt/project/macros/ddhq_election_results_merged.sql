{% macro ddhq_election_results_merged() %}
    -- One-off master backfill under the live incremental feed. Master is
    -- authoritative within its horizon; the incremental table adds only later
    -- dates. A plain union would re-introduce the canceled rows master dropped.
    -- Columns are named rather than positional: each table's order follows its
    -- own CSV header.
    {%- set columns = [
        "race_id",
        "date",
        "race_name",
        "candidate",
        "candidate_id",
        "candidate_party",
        "votes",
        "total_number_of_ballots_in_race",
        "is_winner",
        "number_of_seats_in_election",
        "is_uncontested",
        "election_type",
        "state",
        "office",
        "district",
        "_file_metadata",
    ] %}
    {%- set file_date -%}
        to_date(
            try_to_timestamp(
                regexp_extract(_file_metadata.file_name, 'goodparty_ddhq_([0-9]{8})', 1),
                'yyyyMMdd'
            )
        )
    {%- endset -%}
    {%- set result_key -%}
        race_id,
        coalesce(
            nullif(candidate_id, ''),
            concat('__no_id__', coalesce(candidate, ''), '|', coalesce(votes, ''))
        )
    {%- endset %}
    select {{ columns | join(", ") }}, cast(null as date) as first_delivered_date
    from {{ source("ddhq", "election_results_master") }}

    union all

    -- Each delivery restates its races, so a result appears once per file it is
    -- in. Keep the latest delivery's row per candidate and race, as Airbyte's
    -- deduped stream did. Latest is the date in the file name: redacting a file
    -- moves its modification time, which then only breaks ties. A row with no
    -- usable candidate_id keys on its own values, so each one still reaches the
    -- invalid-rows model. first_delivered_date is the earliest file to carry the
    -- result, which a later restatement or a redaction cannot move.
    select
        {{ columns | join(", ") }},
        min({{ file_date }}) over (
            partition by {{ result_key }}
        ) as first_delivered_date
    from {{ source("ddhq", "election_results") }}
    where
        cast(date as date) > (
            -- coalesce: an empty master makes max() NULL, dropping every row.
            select coalesce(max(cast(date as date)), cast('1900-01-01' as date))
            from {{ source("ddhq", "election_results_master") }}
        )
    qualify
        row_number() over (
            partition by {{ result_key }}
            order by
                {{ file_date }} desc,
                _file_metadata.file_modification_time desc,
                _file_metadata.file_name desc
        )
        = 1
{% endmacro %}
