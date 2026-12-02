{{ config(materialized="sql") }}

-- Pinned exactly and served from the packages volume: dependencies install fresh
-- on each execution, so a PyPI install here fails the build whenever pypi.org
-- resets the connection, and an unpinned release reaches prod untested.
-- environment_version 6 is what keeps callers from needing READ VOLUME.
create or replace function {{ this }} (full_name string)
returns
    struct<
        title:string,
        first:string,
        middle:string,
        last:string,
        suffix:string,
        nickname:string
    >
language
    python environment(
        dependencies
        = '["/Volumes/goodparty_data_catalog/dbt/packages/nameparser-2.8.2-py3-none-any.whl"]',
        environment_version = '6'
    )
as $$
if not full_name:
    return None
from nameparser import HumanName
name = HumanName(full_name)
return {
    "title": name.title or None,
    "first": name.first or None,
    "middle": name.middle or None,
    "last": name.last or None,
    "suffix": name.suffix or None,
    "nickname": name.nickname or None,
}
$$
