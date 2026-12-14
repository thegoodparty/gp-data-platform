{{ config(severity="warn") }}

-- Warns when any source behind the user journey table had not loaded for two
-- days at its latest build. The build itself succeeds on stale inputs, so
-- without this an old table would read as a current one, silently. Every
-- source here syncs at least daily, so two days is one missed sync plus slack.
--
-- Warn rather than error: a stale source should show in the run without
-- failing the build. These sources keep moving between loaders, so the test
-- has failed for long stretches at a time on a move that was already known and
-- already owned, which costs more build than it catches. The rows still name
-- the stale source and its last load, so the report is unchanged.
--
-- Attached to the refresh log rather than the table so the log row is written
-- before this can report, keeping the stale build on record.
with
    latest as (
        select *
        from {{ ref("user_journey_refresh_log") }}
        qualify row_number() over (order by refreshed_at desc) = 1
    ),

    loads as (
        select
            refreshed_at,
            stack(
                4,
                'gp_api',
                -- gp-api has no loader time since the CDC switch; its newest
                -- user edit stands in.
                coalesce(gp_api_loaded_at, gp_api_updated_at),
                'amplitude',
                amplitude_loaded_at,
                'hubspot',
                hubspot_loaded_at,
                'stripe',
                stripe_loaded_at
            ) as (source_name, loaded_at)
        from latest
    )

select source_name, loaded_at, refreshed_at
from loads
where loaded_at is null or loaded_at < refreshed_at - interval 2 days
