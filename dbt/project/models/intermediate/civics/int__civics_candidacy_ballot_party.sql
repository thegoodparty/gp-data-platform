-- The party lines each candidacy appeared under on the ballot, and whether any
-- of them was Democratic or Republican.
--
-- The product's own party cannot answer this: onboarding blocks the two major
-- parties, so a candidate who runs as one switches to Independent to carry on.
-- Nor can the parsed party_affiliation on the vendor models, which reads a
-- fusion ticket (Independent plus Republican) as Independent. This reads every
-- ballot line.
--
-- DDHQ decides wherever it lists a party, BallotReady only where it lists none,
-- and no party at all reads not major. The same order as the candidacy mart's
-- party_affiliation. DDHQ lists one party per candidate, so a fusion ticket
-- DDHQ reports as Independent reads not major even if BallotReady also lists a
-- Republican line. A line on any stage counts, so a
-- major-party primary flags the candidacy even when the general line is a
-- third party.
with
    stages as (
        select gp_candidacy_id, br_candidacy_id, ddhq_candidate_id, ddhq_race_id
        from {{ ref("candidacy_stage") }}
    ),

    -- parties arrives as [{"name"=>"Democratic", "short_name"=>"D"}, ...].
    -- short_name is not usable: local parties reuse I and W.
    br_lines as (
        select
            cast(br_candidacy_id as string) as br_candidacy_id,
            regexp_extract_all(parties, '"name"=>"([^"]*)"', 1) as party_names
        from {{ ref("int__ballotready_s3_candidacies_gated") }}
    ),

    ddhq_lines as (
        select
            cast(candidate_id as string) as ddhq_candidate_id,
            cast(ddhq_race_id as string) as ddhq_race_id,
            nullif(trim(candidate_party), '') as party_name
        from {{ ref("stg_ddhq__election_results") }}
    ),

    by_candidacy as (
        select
            s.gp_candidacy_id,
            array_sort(
                array_distinct(flatten(collect_list(b.party_names)))
            ) as br_party_names,
            array_sort(collect_set(d.party_name)) as ddhq_party_names
        from stages as s
        left join br_lines as b on b.br_candidacy_id = s.br_candidacy_id
        left join
            ddhq_lines as d
            on d.ddhq_candidate_id = s.ddhq_candidate_id
            and d.ddhq_race_id = s.ddhq_race_id
        group by s.gp_candidacy_id
    )

select
    gp_candidacy_id,
    br_party_names,
    ddhq_party_names,
    case
        when size(ddhq_party_names) > 0
        then 'ddhq'
        when size(br_party_names) > 0
        then 'ballotready'
    end as ballot_party_source,
    -- Any label naming either party counts, including state variants such as
    -- Democratic-Farmer-Labor and self-described ones such as Moderate Democrat.
    case
        ballot_party_source
        when 'ballotready'
        then exists (br_party_names, n -> n rlike '(?i)democrat|republican')
        when 'ddhq'
        then exists (ddhq_party_names, n -> n rlike '(?i)democrat|republican')
        else false
    end as ran_as_major_party
from by_candidacy
