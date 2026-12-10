-- Each DDHQ result row as delivered, with its file's date. Reads the delivery
-- feed alone: the results staging model swaps in the master backfill for older
-- dates, which drops the record of when each file arrived.
with
    source as (select * from {{ source("ddhq", "election_results") }}),

    renamed as (
        select
            cast(cast(nullif(candidate_id, '') as float) as int) as candidate_id,
            cast(try_cast(race_id as float) as int) as ddhq_race_id,
            {{ cast_to_boolean("is_winner", ["y"], ["n"]) }} as is_winner,
            _file_metadata.file_name as source_file,
            -- The date in the file name, not the modification time: a redacted or
            -- re-edited file would otherwise move every result first sent in it.
            to_date(
                try_to_timestamp(
                    regexp_extract(
                        _file_metadata.file_name, 'goodparty_ddhq_([0-9]{8})', 1
                    ),
                    'yyyyMMdd'
                )
            ) as delivered_on
        from source
    )

select *
from renamed
where
    candidate_id is not null
    and ddhq_race_id is not null
    and {{ dsar_not_suppressed("candidate_id", "ddhq_candidate_id") }}
