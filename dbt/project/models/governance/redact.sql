{{ config(materialized="sql") }}

-- The confidential mask: a null of the same type, so a masked reader sees an
-- empty value rather than an error on any date, number or string column.
{{ governance_redact_body() }}
;
