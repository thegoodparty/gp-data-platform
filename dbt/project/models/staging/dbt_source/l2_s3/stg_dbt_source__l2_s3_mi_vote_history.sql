-- The raw table carries no classified tag, so the row filter would give analyst
-- no rows. Columns are LALVOTERID plus per-election turnout, with no person
-- attributes, so the table is open to analyst.
-- Schema evolution lets this view follow columns L2 drops without a rebuild.
{{
    config(
        post_hook="alter view {{ this }} with schema evolution",
        databricks_tags={"classified": "true"},
    )
}}

select *
from {{ source("dbt_source", "l2_s3_mi_vote_history") }}
