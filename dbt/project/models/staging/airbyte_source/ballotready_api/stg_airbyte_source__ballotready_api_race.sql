-- Races BallotReady still publishes. A superseded copy is excluded here so every
-- consumer sees one race per stage; read the _with_superseded model only where an
-- id that already left BallotReady must still resolve. A future race the weekly
-- listing no longer returns is kept and flagged with is_missing_upstream, so
-- consumers that hold a reference to it still resolve and each decides whether
-- to show it.
select * except (is_superseded, superseded_by_database_id)
from {{ ref("stg_airbyte_source__ballotready_api_race_with_superseded") }}
where not is_superseded
