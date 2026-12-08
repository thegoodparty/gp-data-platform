{{
    config(
        materialized="incremental",
        incremental_strategy="merge",
        unique_key="id",
    )
}}


with

    /*
        Geo_ids on position are not unique, so we need to dedup when selecting a parent_id.
        Geo_ids present a unique identifier regarding location information like slug (i.e. ny-queens-new-york)
    */
    deduped_geo_id_for_parent as (
        select *
        from {{ ref("int__enhanced_position") }}
        qualify row_number() over (partition by geo_id order by population desc) = 1
    ),
    enhanced_position as (
        select
            tbl_pos.id,
            tbl_pos.created_at,
            tbl_pos.updated_at,
            tbl_pos.br_database_id,
            tbl_pos.name,
            tbl_pos.slug,
            tbl_pos.geo_id,
            tbl_pos.mtfcc,
            tbl_pos.state,
            tbl_pos.city_largest,
            tbl_pos.county_name,
            tbl_pos.population,
            tbl_pos.density,
            tbl_pos.income_household_median,
            tbl_pos.unemployment_rate,
            tbl_pos.home_value,
            tbl_geo_id.parent_geo_id
        from {{ ref("int__enhanced_position") }} as tbl_pos
        left join
            {{ ref("int__geo_id_attributes") }} as tbl_geo_id
            on tbl_pos.geo_id = tbl_geo_id.geo_id
            and tbl_pos.mtfcc = tbl_geo_id.mtfcc
        {% if is_incremental() %}
            -- The second arm admits positions this table has never held, whatever
            -- their updated_at: a backfilled position (seed
            -- ballotready_api_position_backfill) is older than the high-water mark.
            where
                tbl_pos.updated_at > (select max(updated_at) from {{ this }})
                or tbl_pos.br_database_id not in (
                    select br_database_id
                    from {{ this }}
                    where br_database_id is not null
                )
        {% endif %}
    ),
    with_parent_id as (
        select
            tbl_pos.id,
            tbl_pos.created_at,
            tbl_pos.updated_at,
            tbl_pos.br_database_id,
            tbl_pos.name,
            tbl_pos.slug,
            tbl_pos.geo_id,
            tbl_pos.mtfcc,
            tbl_pos.state,
            tbl_pos.city_largest,
            tbl_pos.county_name,
            tbl_pos.population,
            tbl_pos.density,
            tbl_pos.income_household_median,
            tbl_pos.unemployment_rate,
            tbl_pos.home_value,
            tbl_pos_parent.id as parent_id
        from enhanced_position as tbl_pos
        left join
            deduped_geo_id_for_parent as tbl_pos_parent
            on tbl_pos.parent_geo_id = tbl_pos_parent.geo_id

    )

select *
from with_parent_id
