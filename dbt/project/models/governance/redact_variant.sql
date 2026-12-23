{{ config(materialized="sql") }}

-- The confidential mask for ABAC policies: null of any column's own type.
-- A VARIANT-typed mask is the only form that covers MAP, ARRAY and STRUCT as
-- well as the scalars; a STRING mask errors on those with
-- COLUMN_MASKS_INCOMPATIBLE_RETURN_TYPE. Databricks casts the column to
-- VARIANT before the call and the NULL back to the column's type, so a masked
-- reader sees an empty value on every type. MAP and ARRAY need Runtime 19+.
create or replace function {{ this }} (value variant)
returns variant deterministic
return cast(null as variant)
;
