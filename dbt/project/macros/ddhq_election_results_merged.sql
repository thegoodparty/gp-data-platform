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
    select {{ columns | join(", ") }}
    from {{ source("ddhq", "election_results_master") }}

    union all

    -- Each delivery restates its races, so a result appears once per file it is
    -- in. Keep the latest file's row per candidate and race, as Airbyte's deduped
    -- stream did: the cursor was the file's modification time.
    select {{ columns | join(", ") }}
    from {{ source("ddhq", "election_results") }}
    where
        cast(date as date) > (
            -- coalesce: an empty master makes max() NULL, dropping every row.
            select coalesce(max(cast(date as date)), cast('1900-01-01' as date))
            from {{ source("ddhq", "election_results_master") }}
        )
    qualify
        row_number() over (
            partition by race_id, candidate_id
            order by
                _file_metadata.file_modification_time desc,
                _file_metadata.file_name desc
        )
        = 1
{% endmacro %}
