-- Current positions plus the retired ones a gp-api organization still points
-- at. gp-api stores Position ids on organizations, and the nightly swap
-- deletes any row missing here, so a retired position would leave those
-- organizations with a dangling reference. A kept row is the last version we
-- published; its district is dropped when that district is gone, so the
-- Position to District foreign key still holds.
with
    current_positions as (
        select * from {{ ref("int__election_api_position_current") }}
    ),

    referenced_ids as (
        select distinct position_id
        from {{ ref("stg_airbyte_source__gp_api_db_organization") }}
        where position_id is not null
    ),

    last_published as (
        select *
        from {{ ref("snapshot__int__election_api_position_current") }}
        qualify row_number() over (partition by id order by dbt_valid_from desc) = 1
    ),

    retained_positions as (
        select
            last_published.id,
            last_published.br_database_id,
            last_published.br_position_id,
            last_published.name,
            last_published.state,
            last_published.level,
            district.id as district_id,
            last_published.created_at,
            last_published.updated_at,
            last_published.is_win_icp,
            last_published.is_serve_icp,
            last_published.salary
        from last_published
        inner join referenced_ids on referenced_ids.position_id = last_published.id
        left anti join current_positions on current_positions.id = last_published.id
        -- A retired BallotReady id can come back under a new position; the
        -- current row wins so the br id unique keys hold.
        left anti join
            current_positions as current_by_br
            on current_by_br.br_database_id = last_published.br_database_id
        left join
            {{ ref("m_election_api__district") }} as district
            on district.id = last_published.district_id
    )

select
    id,
    br_database_id,
    br_position_id,
    name,
    state,
    level,
    district_id,
    created_at,
    updated_at,
    is_win_icp,
    is_serve_icp,
    salary
from current_positions
union all
select *
from retained_positions
