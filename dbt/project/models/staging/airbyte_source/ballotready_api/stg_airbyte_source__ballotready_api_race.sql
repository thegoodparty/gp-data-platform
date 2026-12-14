-- Races BallotReady still publishes. A superseded copy is excluded here so every
-- consumer sees one race per stage, and so is a future race the weekly listing no
-- longer returns; read the _with_superseded model only where an id that
-- already left BallotReady must still resolve.
select * except (is_superseded, superseded_by_database_id, is_missing_upstream)
from {{ ref("stg_airbyte_source__ballotready_api_race_with_superseded") }}
where not is_superseded and not is_missing_upstream
