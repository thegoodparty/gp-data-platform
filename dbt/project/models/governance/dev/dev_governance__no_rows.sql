-- The dev catalog's copy, for the policies attached there. Prod only: the
-- policy names this exact object, so a CI or dev build must not touch it.
{{
    config(
        materialized="sql",
        database="dev",
        schema="governance",
        alias="no_rows",
        enabled=(target.name == "prod"),
    )
}}

{{ governance_no_rows_body() }}
;
