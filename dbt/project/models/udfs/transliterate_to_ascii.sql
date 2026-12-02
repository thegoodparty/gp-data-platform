{{ config(materialized="sql") }}

-- Databricks caps a query at 5 Python UDF references, so a model cannot call
-- this more than five times; apply it once over a column rather than per case.
-- Pinned and served from the packages volume for the same reason as
-- parse_human_name: a PyPI install here fails the build when pypi.org resets.
create or replace function {{ this }} (value string)
returns string
language
    python environment(
        dependencies
        = '["/Volumes/goodparty_data_catalog/dbt/packages/Unidecode-1.4.0-py3-none-any.whl"]',
        environment_version = '6'
    )
as $$
if not value:
    return value
from unidecode import unidecode
return unidecode(value)
$$
