{{ config(severity="error", tags=["monthly"]) }}

-- Served voter rows must not lag the latest L2 load in
-- int__l2_nationwide_uniform_w_haystaq by more than a day. gp_api_voters copies
-- loaded_at into updated_at, so a prod-target rebuild leaves each state's max
-- equal. A run that writes only the working-schema copy leaves
-- mart_gp_api.gp_api_voters on the previous L2 cycle while the working copy and
-- upstream look fresh, which this catches by reading the served relation by
-- name instead of ref("gp_api_voters").
--
-- The one-day bound lets a new L2 load merge during the multi-hour
-- gp_api_voters build without failing a coherent rebuild; a stale cycle is
-- weeks behind. Tagged monthly so CI and the nightly skip it, like
-- gp_api_voters.
{% set max_unmerged_days = 1 %}

with
    -- Kept so selecting gp_api_voters also selects this test.
    built_model as (
        select state as state, max(updated_at) as updated_at
        from {{ ref("gp_api_voters") }}
        group by state
    ),
    served as (
        select state as state, max(updated_at) as served_max_updated_at
        from goodparty_data_catalog.mart_gp_api.gp_api_voters
        group by state
    ),
    upstream as (
        select state_postal_code as state, max(loaded_at) as upstream_max_loaded_at
        from {{ ref("int__l2_nationwide_uniform_w_haystaq") }}
        group by state_postal_code
    ),
    compared as (
        select
            coalesce(served.state, upstream.state) as state,
            served.served_max_updated_at,
            upstream.upstream_max_loaded_at,
            built_model.updated_at as built_copy_max_updated_at,
            case
                when served.served_max_updated_at is null
                then 'served_missing_or_null'
                when upstream.upstream_max_loaded_at is null
                then 'upstream_missing_or_null'
                when
                    upstream.upstream_max_loaded_at > served.served_max_updated_at
                    and upstream.upstream_max_loaded_at
                    < current_timestamp() - interval {{ max_unmerged_days }} days
                then 'served_behind_upstream'
            end as failure
        from served
        full outer join upstream on served.state = upstream.state
        left join
            built_model on coalesce(served.state, upstream.state) = built_model.state
    )

select *
from compared
where failure is not null
