-- Civics mart candidacy table.
-- 2025 HubSpot archive UNION 2026+ 4-way FOJ over BR + TS + DDHQ + gp_api,
-- joined on gp_candidacy_id (cluster earliest-member mint; matched providers
-- adopt the canonical via int__civics_er_canonical_ids). Per-column precedence
-- rules: see the candidacy model description in m_civics.yaml.
{%- set gp_api_wins_cols = [
    "hubspot_contact_id",
    "candidate_id_source",
    "candidate_office",
    "official_office_name",
    "office_level",
    "is_partisan",
    "primary_election_date",
    "primary_runoff_election_date",
    "general_election_date",
    "general_runoff_election_date",
    "created_at",
    "updated_at",
] %}
{# Subset of gp_api_wins_cols that DDHQ also supplies. The loop adds DDHQ
   to the coalesce chain only for cols listed here; cols in gp_api_wins_cols
   but NOT here render a 3-way coalesce(gp_api, br, ts) instead. #}
{%- set ddhq_fallback_cols = [
    "candidate_id_source",
    "candidate_office",
    "official_office_name",
    "office_level",
    "general_election_date",
    "created_at",
    "updated_at",
] %}

with
    archive_2025 as (
        select
            gp_candidacy_id,
            gp_candidate_id,
            gp_election_id,
            -- Column order must match merged_since_2026
            product_campaign_id,
            hubspot_contact_id,
            hubspot_company_ids,
            candidate_id_source,
            party_affiliation,
            is_open_seat,
            candidate_office,
            official_office_name,
            office_level,
            candidacy_result,
            is_pledged,
            is_verified,
            verification_status_reason,
            is_partisan,
            primary_election_date,
            primary_runoff_election_date,
            general_election_date,
            general_runoff_election_date,
            viability_score,
            win_number,
            win_number_model,
            created_at,
            updated_at,
            is_incumbent,
            office_type,
            br_position_database_id,
            score_viability_automated,
            -- 'gp_api' when the archive linked a product campaign (HubSpot
            -- company id, or the email backfill), so the tag means the same
            -- thing on both sides of the union.
            array_compact(
                array(
                    'hubspot',
                    case when has_ddhq_match then 'ddhq' end,
                    case when product_campaign_id is not null then 'gp_api' end
                )
            ) as source_systems,
            true as is_archive
        from {{ ref("int__civics_candidacy_2025") }}
    ),

    -- Four-way FOJ. TS / DDHQ / gp_api int models all remap clustered rows
    -- to the canonical gp_candidacy_id via int__civics_er_canonical_ids, so a
    -- FOJ on gp_candidacy_id auto-merges matched quadruples. Unmatched rows
    -- on any side pass through with NULLs on absent providers.
    merged_since_2026 as (
        select
            coalesce(
                gp_api.gp_candidacy_id,
                br.gp_candidacy_id,
                ts.gp_candidacy_id,
                ddhq.gp_candidacy_id
            ) as gp_candidacy_id,
            coalesce(
                gp_api.gp_candidate_id,
                br.gp_candidate_id,
                ts.gp_candidate_id,
                ddhq.gp_candidate_id
            ) as gp_candidate_id,
            coalesce(
                gp_api.gp_election_id,
                br.gp_election_id,
                ts.gp_election_id,
                ddhq.gp_election_id
            ) as gp_election_id,
            -- gp_api-only columns
            gp_api.product_campaign_id,
            -- gp_api wins, then BR > TS > DDHQ (where applicable)
            {% for col in gp_api_wins_cols %}
                {% if col in ddhq_fallback_cols %}
                    coalesce(
                        gp_api.{{ col }}, br.{{ col }}, ts.{{ col }}, ddhq.{{ col }}
                    ) as {{ col }},
                {% else %}
                    coalesce(gp_api.{{ col }}, br.{{ col }}, ts.{{ col }}) as {{ col }},
                {% endif %}
            {% endfor %}
            -- hubspot_company_ids: gp_api carries the HubSpot company id (from the
            -- campaign); BR/TS/DDHQ do not set it.
            coalesce(
                gp_api.hubspot_company_ids, br.hubspot_company_ids
            ) as hubspot_company_ids,
            -- party_affiliation: the ballot decides, so DDHQ > BR > TS, and the
            -- product's sign-up answer only when no vendor has a party. Sign-up
            -- blocks Democrat and Republican, so a product-first order hid every
            -- major-party candidate.
            coalesce(
                ddhq.party_affiliation,
                br.party_affiliation,
                ts.party_affiliation,
                gp_api.party_affiliation
            ) as party_affiliation,
            -- candidacy_result: DDHQ remains authoritative for results.
            coalesce(
                ddhq.candidacy_result,
                br.candidacy_result,
                ts.candidacy_result,
                gp_api.candidacy_result
            ) as candidacy_result,
            -- is_open_seat: BR > TS > DDHQ; gp_api carries no value.
            coalesce(
                br.is_open_seat, ts.is_open_seat, ddhq.is_open_seat
            ) as is_open_seat,
            -- gp_api wins (only source) for these PD-native flags.
            gp_api.is_pledged,
            gp_api.is_verified,
            gp_api.verification_status_reason,
            -- TS is the only provider carrying is_incumbent (BR's candidacy
            -- feed has none; gp_api/DDHQ excluded). Precedence against the
            -- office-holder derivation is settled in the final select.
            ts.is_incumbent,
            -- office_type: BR > gp_api > DDHQ. BR derives office_type from
            -- BallotReady's normalized position name (low Other rate); gp_api
            -- derives it from raw onboarding free-text (high Other rate), so
            -- prefer BR when a matched BR row exists. TS carries none at this grain.
            -- PR2 supersedes this for positioned rows via the
            -- int__civics_position_office_type crosswalk; this ordering remains
            -- the fallback when br_position_database_id is null.
            coalesce(
                br.office_type, gp_api.office_type, ddhq.office_type
            ) as office_type,
            -- br_position_database_id: gp_api > BR > TS. DDHQ doesn't carry it.
            coalesce(
                gp_api.br_position_database_id,
                br.br_position_database_id,
                ts.br_position_database_id
            ) as br_position_database_id,
            -- No 2026+ provider computes viability (TS's MLflow gap-filler was
            -- removed with the fuzzy-dedupe pipeline); only 2025-archive rows
            -- carry values. The broad score lives on candidacy_scored.
            -- win_number / win_number_model: BallotReady leaves them null, so this
            -- side is empty; only the 2025-archive rows above carry values.
            coalesce(br.viability_score, ts.viability_score) as viability_score,
            br.win_number,
            br.win_number_model,
            ts.score_viability_automated,
            array_compact(
                array(
                    case when br.gp_candidacy_id is not null then 'ballotready' end,
                    case when ts.gp_candidacy_id is not null then 'techspeed' end,
                    case when ddhq.gp_candidacy_id is not null then 'ddhq' end,
                    case when gp_api.gp_candidacy_id is not null then 'gp_api' end
                )
            ) as source_systems,
            false as is_archive
        from {{ ref("int__civics_candidacy_ballotready") }} as br
        full outer join
            {{ ref("int__civics_candidacy_techspeed") }} as ts
            on br.gp_candidacy_id = ts.gp_candidacy_id
        full outer join
            {{ ref("int__civics_candidacy_ddhq") }} as ddhq
            on coalesce(br.gp_candidacy_id, ts.gp_candidacy_id) = ddhq.gp_candidacy_id
        full outer join
            {{ ref("int__civics_candidacy_gp_api") }} as gp_api
            on coalesce(br.gp_candidacy_id, ts.gp_candidacy_id, ddhq.gp_candidacy_id)
            = gp_api.gp_candidacy_id
    ),

    combined as (
        select
            gp_candidacy_id,
            gp_candidate_id,
            gp_election_id,
            product_campaign_id,
            hubspot_contact_id,
            hubspot_company_ids,
            candidate_id_source,
            party_affiliation,
            is_open_seat,
            candidate_office,
            official_office_name,
            office_level,
            candidacy_result,
            is_pledged,
            is_verified,
            verification_status_reason,
            is_partisan,
            primary_election_date,
            primary_runoff_election_date,
            general_election_date,
            general_runoff_election_date,
            viability_score,
            win_number,
            win_number_model,
            created_at,
            updated_at,
            is_incumbent,
            office_type,
            br_position_database_id,
            score_viability_automated,
            source_systems,
            is_archive
        from archive_2025
        union all
        select
            gp_candidacy_id,
            gp_candidate_id,
            gp_election_id,
            product_campaign_id,
            hubspot_contact_id,
            hubspot_company_ids,
            candidate_id_source,
            party_affiliation,
            is_open_seat,
            candidate_office,
            official_office_name,
            office_level,
            candidacy_result,
            is_pledged,
            is_verified,
            verification_status_reason,
            is_partisan,
            primary_election_date,
            primary_runoff_election_date,
            general_election_date,
            general_runoff_election_date,
            viability_score,
            win_number,
            win_number_model,
            created_at,
            updated_at,
            is_incumbent,
            office_type,
            br_position_database_id,
            score_viability_automated,
            source_systems,
            is_archive
        from merged_since_2026
    ),

    deduplicated as (
        select *
        from combined
        qualify
            row_number() over (partition by gp_candidacy_id order by updated_at desc)
            = 1
    ),

    -- Restricts candidacy_stage rows to those whose election/position context
    -- matches the deduped candidacy. Upstream gp_candidacy_id collisions can
    -- attach stage rows from a different race to a candidacy, which would
    -- otherwise let us pick a stage outcome that doesn't belong to this
    -- mart row. The equality predicates are NULL-tolerant: when either side
    -- lacks context (common for 2025 archive rows), the stage row is kept.
    --
    -- Also drops stage rows backed ONLY by gp_api (source_systems exactly
    -- ['gp_api']): those record the campaign's pledged (intended) race, not
    -- ballot evidence, so counting them as stage advancement would show
    -- product signups as live general-election candidates even after a lost
    -- primary. Any other source keeps counting, and the null-safe equality
    -- keeps NULL source_systems rows -- fail open, like the context
    -- predicates above. The rows stay in candidacy_stage itself (product
    -- linkage, person resolution); they are only excluded from stage
    -- derivation here.
    candidacy_stages_in_context as (
        select
            cs.gp_candidacy_id,
            cs.election_stage,
            cs.election_result,
            cs.updated_at,
            {{ election_stage_funnel_rank("cs.election_stage") }} as stage_rank
        from {{ ref("candidacy_stage") }} as cs
        left join
            {{ ref("election_stage") }} as es
            on cs.gp_election_stage_id = es.gp_election_stage_id
        inner join
            deduplicated as d
            on cs.gp_candidacy_id = d.gp_candidacy_id
            and (
                es.gp_election_id is null
                or d.gp_election_id is null
                or es.gp_election_id = d.gp_election_id
            )
            and (
                es.br_position_id is null
                or d.br_position_database_id is null
                or es.br_position_id = d.br_position_database_id
            )
        where
            cs.election_stage is not null
            and not (cs.source_systems <=> array('gp_api'))
    ),

    -- Deepest stage the candidacy has REACHED. Unlike the decided rollup below,
    -- this keeps stages that have a candidacy_stage row but no result yet (an
    -- upcoming general, or a runoff that has not been called). Ordering: deepest
    -- stage first; within a stage prefer a row that already carries a result;
    -- updated_at breaks remaining ties (a known candidacy_stage data-quality
    -- issue tracked separately). This is what `latest_stage_reached` /
    -- `latest_stage_result` expose, so the pair can surface a still-undecided
    -- stage (result NULL) that the candidacy has advanced to.
    latest_stage_per_candidacy as (
        select
            gp_candidacy_id,
            election_stage as latest_stage_reached,
            election_result as latest_stage_result
        from candidacy_stages_in_context
        qualify
            row_number() over (
                partition by gp_candidacy_id
                order by
                    stage_rank desc,
                    case when election_result is not null then 1 else 0 end desc,
                    updated_at desc nulls last
            )
            = 1
    ),

    -- Deepest stage that has actually been DECIDED (non-null result). Used to
    -- read the last known outcome when the candidacy has advanced to a
    -- still-undecided deeper stage. A decided result only becomes the final
    -- candidacy_result when it lands on the race's terminal (general) stage;
    -- an interim decided stage (e.g. won the primary while the general is
    -- pending) leaves candidacy_result NULL.
    last_decided_stage_per_candidacy as (
        select
            gp_candidacy_id,
            election_stage as decided_stage,
            election_result as decided_result,
            stage_rank as decided_stage_rank
        from candidacy_stages_in_context
        where election_result is not null
        qualify
            row_number() over (
                partition by gp_candidacy_id
                order by stage_rank desc, updated_at desc nulls last
            )
            = 1
    ),

    -- Deepest stage that EXISTS for a race, from election_stage. This tells us
    -- whether a decided primary is actually the deciding contest: when the race
    -- has no general (e.g. unopposed or a single-stage local race), the deepest
    -- race stage is the primary itself, so a primary win is a seat win rather
    -- than merely advancing.
    --
    -- Grain: (gp_election_id, br_position_id). gp_election_id is NOT guaranteed to
    -- be one office/race - some span many positions (the largest has 754) - so a
    -- per-election max would borrow a deeper stage (e.g. a general) from a
    -- different office and wrongly demote a primary win to NULL. Keying on the
    -- position avoids that cross-office leak.
    --
    -- The `> 0` guard excludes NULL and unrecognised stage_type (the macro ranks
    -- both 0 via its else arm), which would otherwise zero out the race depth and
    -- spuriously promote any decided stage (decided_stage_rank >= 0 is always
    -- true).
    --
    -- NOTE: keys off the stages BallotReady has loaded, so it does not capture
    -- jurisdictions where a majority at the primary wins the seat outright while a
    -- general is still scheduled (a known follow-up).
    race_final_stage_by_position as (
        select
            gp_election_id,
            br_position_id,
            max({{ election_stage_funnel_rank("stage_type") }}) as race_max_stage_rank
        from {{ ref("election_stage") }}
        where
            gp_election_id is not null
            and br_position_id is not null
            and {{ election_stage_funnel_rank("stage_type") }} > 0
        group by gp_election_id, br_position_id
    ),

    -- Per-election fallback for candidacies with no br_position_database_id (can't
    -- key on position). This CAN overstate race depth when the election spans
    -- multiple offices, so it is used ONLY when the candidacy has no position.
    -- A canonical race/office id would remove the need for it (upstream follow-up).
    race_final_stage_by_election as (
        select
            gp_election_id,
            max({{ election_stage_funnel_rank("stage_type") }}) as race_max_stage_rank
        from {{ ref("election_stage") }}
        where
            gp_election_id is not null
            and {{ election_stage_funnel_rank("stage_type") }} > 0
        group by gp_election_id
    ),

    -- Effective race depth per candidacy: position grain when the candidacy has a
    -- br_position_database_id, else the per-election fallback. A positioned
    -- candidacy whose position has no ranked stage rows gets NULL, which
    -- conservatively keeps a primary win NULL rather than promoting it.
    race_context as (
        select
            d.gp_candidacy_id,
            case
                when d.br_position_database_id is not null
                then rp.race_max_stage_rank
                else re.race_max_stage_rank
            end as race_max_stage_rank
        from deduplicated as d
        left join
            race_final_stage_by_position as rp
            on rp.gp_election_id = d.gp_election_id
            and rp.br_position_id = d.br_position_database_id
        left join
            race_final_stage_by_election as re on re.gp_election_id = d.gp_election_id
    ),

    person_ids as (
        select record_key, gp_person_id
        from {{ ref("int__civics_person_canonical_ids") }}
    ),

    campaign_user as (
        select
            cast(campaign_id as string) as campaign_id,
            cast(user_id as string) as user_id
        from {{ ref("campaigns") }}
        where is_latest_version and user_id is not null
    ),

    -- Rollup of the person resolved on the candidacy's stage rows (covers
    -- BR / DDHQ / TS grains). One person per candidacy by construction.
    stage_person as (
        select gp_candidacy_id, min(gp_person_id) as gp_person_id
        from {{ ref("candidacy_stage") }}
        where gp_person_id is not null
        group by gp_candidacy_id
    ),

    -- gp_person_id: min over the person reached by HubSpot contact, product
    -- campaign -> user, and the candidacy's stage rows. Carries the contest
    -- date and position alongside it for the incumbency test below.
    candidacy_person as (
        select
            d.gp_candidacy_id,
            d.br_position_database_id,
            coalesce(
                d.general_election_date,
                d.primary_election_date,
                d.general_runoff_election_date,
                d.primary_runoff_election_date
            ) as election_day,
            least(
                d.primary_election_date,
                d.general_election_date,
                d.primary_runoff_election_date,
                d.general_runoff_election_date
            ) as first_election_day,
            least(hp.gp_person_id, gpp.gp_person_id, sp.gp_person_id) as gp_person_id
        from deduplicated as d
        left join
            person_ids as hp
            on hp.record_key = 'hubspot|' || cast(d.hubspot_contact_id as string)
        left join
            campaign_user as cu
            on cu.campaign_id = cast(d.product_campaign_id as string)
        left join person_ids as gpp on gpp.record_key = 'gp_api|' || cu.user_id
        left join stage_person as sp on sp.gp_candidacy_id = d.gp_candidacy_id
    ),

    -- Incumbency reconstructed from BR office-holder terms: does this candidate
    -- already hold the position they are running for on election day? The BR
    -- candidacy feed carries no incumbency field, and TS's flag covers only
    -- the candidacies it enriched and marks some sitting incumbents as
    -- challengers, so this is both the fallback and the check on TS.
    --
    -- Matched on the canonical person id, or on first+last name. The name arm
    -- compensates for a person-resolution gap: product sign-ups are routinely
    -- not linked to their BR office-holder record, and it supplies 30% of the
    -- incumbent flags on the 2026 product base. Position and term window pin
    -- the comparison to that seat's few holders, which is what makes bare name
    -- equality safe here; a 10-case audit found no collisions. Drop the name
    -- arm once person resolution links these records.
    --
    -- FALSE means BR shows the seat on election day in someone else's hands,
    -- or vacant (a vacancy term carries no person, and nobody is the incumbent
    -- of an empty seat). Either way this candidate does not hold it. It is only
    -- assertable once we know who the candidate is, so a candidacy with no
    -- resolved person, like a position with no covering term, stays NULL:
    -- unknown, not challenger.
    --
    -- Two seat keys. BR position ids are cycle-specific, so a holder elected
    -- under an earlier cycle's id is invisible to the exact id; normalized
    -- position plus geo recovers those.
    position_seat as (
        select
            cast(database_id as bigint) as br_position_id,
            cast(
                normalized_position.`databaseId` as bigint
            ) as br_normalized_position_id,
            geo_id,
            lower(trim(name)) as position_name
        from {{ ref("stg_airbyte_source__ballotready_api_position") }}
        where database_id is not null
    ),

    candidacy_seat as (
        select
            cp.gp_candidacy_id,
            cp.gp_person_id,
            cp.br_position_database_id,
            cp.election_day,
            cp.first_election_day,
            lower(trim(p.first_name)) as first_name,
            lower(trim(p.last_name)) as last_name,
            ps.br_normalized_position_id,
            ps.geo_id,
            ps.position_name
        from candidacy_person as cp
        left join {{ ref("people") }} as p on cp.gp_person_id = p.gp_person_id
        left join position_seat as ps on cp.br_position_database_id = ps.br_position_id
        where cp.gp_person_id is not null
    ),

    -- A winner's new term can start before the coalesced election_day (a race
    -- decided at the primary) and would prove they already held the seat, so
    -- a term minted from the candidacy's own result does not count once it
    -- starts on or after the candidacy's first stage. One that starts earlier
    -- came from a special election folded into the candidacy, and its winner
    -- does hold the seat.
    own_br_candidacy as (
        select distinct
            gp_candidacy_id, cast(br_candidacy_id as string) as br_candidacy_id
        from {{ ref("candidacy_stage") }}
        where br_candidacy_id is not null
    ),

    -- A null term_start_date would backdate the holder across cycles they may
    -- not have served, so those terms are dropped; a null term_end_date reads
    -- as no scheduled end, still serving.
    term_seat as (
        select
            t.gp_person_id,
            lower(trim(t.first_name)) as first_name,
            lower(trim(t.last_name)) as last_name,
            t.is_vacant,
            t.term_start_date,
            t.term_end_date,
            t.br_position_id,
            cast(t.br_candidacy_id as string) as br_candidacy_id,
            ps.br_normalized_position_id,
            ps.geo_id,
            ps.position_name
        from {{ ref("elected_official_terms") }} as t
        left join position_seat as ps on t.br_position_id = ps.br_position_id
        where t.term_start_date is not null
    ),

    covering_exact as (
        select
            cs.gp_candidacy_id,
            -- Vacancy terms keep the prior holder's name, so they must never
            -- satisfy the name arm. They still count as coverage, which is
            -- what makes an empty seat read FALSE.
            max(
                case
                    when ts.is_vacant
                    then 0
                    when
                        ts.gp_person_id = cs.gp_person_id
                        or (
                            ts.first_name = cs.first_name
                            and ts.last_name = cs.last_name
                        )
                    then 1
                    else 0
                end
            )
            = 1 as is_incumbent
        from candidacy_seat as cs
        inner join
            term_seat as ts
            on ts.br_position_id = cs.br_position_database_id
            and ts.term_start_date <= cs.election_day
            and (ts.term_end_date is null or ts.term_end_date >= cs.election_day)
        left join
            own_br_candidacy as own
            on own.gp_candidacy_id = cs.gp_candidacy_id
            and own.br_candidacy_id = ts.br_candidacy_id
            and ts.term_start_date >= cs.first_election_day
        where own.gp_candidacy_id is null
        group by cs.gp_candidacy_id
    ),

    -- The normalized key spans every seat of that type in the geo, so on a
    -- multi-seat body it also reaches seats the candidate is not running for.
    -- Matching position names keeps this leg on the candidate's own seat, and
    -- the guard sits in the join rather than the max() so another seat's
    -- holder does not count as coverage and read the candidate as challenger.
    covering_recovered as (
        select
            cs.gp_candidacy_id,
            max(
                case
                    when ts.is_vacant
                    then 0
                    when
                        ts.gp_person_id = cs.gp_person_id
                        or (
                            ts.first_name = cs.first_name
                            and ts.last_name = cs.last_name
                        )
                    then 1
                    else 0
                end
            )
            = 1 as is_incumbent
        from candidacy_seat as cs
        inner join
            term_seat as ts
            on ts.br_normalized_position_id = cs.br_normalized_position_id
            and ts.geo_id = cs.geo_id
            and ts.position_name = cs.position_name
            and ts.term_start_date <= cs.election_day
            and (ts.term_end_date is null or ts.term_end_date >= cs.election_day)
        left join
            own_br_candidacy as own
            on own.gp_candidacy_id = cs.gp_candidacy_id
            and own.br_candidacy_id = ts.br_candidacy_id
            and ts.term_start_date >= cs.first_election_day
        where own.gp_candidacy_id is null
        group by cs.gp_candidacy_id
    ),

    -- greatest(), not coalesce(): Databricks greatest() skips nulls, so either
    -- leg can establish TRUE and the exact leg's FALSE cannot mask a
    -- cross-cycle holder.
    incumbency as (
        select
            cs.gp_candidacy_id,
            greatest(ex.is_incumbent, rc.is_incumbent) as is_incumbent
        from candidacy_seat as cs
        left join covering_exact as ex on cs.gp_candidacy_id = ex.gp_candidacy_id
        left join covering_recovered as rc on cs.gp_candidacy_id = rc.gp_candidacy_id
    )

select
    deduplicated.gp_candidacy_id,
    cp.gp_person_id,
    deduplicated.gp_candidate_id,
    deduplicated.gp_election_id,
    deduplicated.product_campaign_id,
    deduplicated.hubspot_contact_id,
    deduplicated.hubspot_company_ids,
    deduplicated.candidate_id_source,
    deduplicated.party_affiliation,
    -- A hand-verified override wins outright. Otherwise a BR term placing this
    -- person in the seat on election day is positive proof and beats TS,
    -- which has marked sitting incumbents as challengers. TS still beats BR's
    -- "someone else holds it" verdict: a web audit of those disagreements
    -- found BR's holder file lagging mid-term resignations, appointments and
    -- seat renumbering more often than TS was wrong, and the name arm above
    -- misses middle names and initials. The negative verdict fills in where
    -- TS is silent.
    case
        when incumbency_override.is_incumbent is not null
        then incumbency_override.is_incumbent
        when inc.is_incumbent
        then true
        else coalesce(deduplicated.is_incumbent, inc.is_incumbent)
    end as is_incumbent,
    deduplicated.is_open_seat,
    deduplicated.candidate_office,
    deduplicated.official_office_name,
    deduplicated.office_level,
    -- positioned rows inherit the canonical office_type from the
    -- position crosswalk whenever it classifies the position (non-Other).
    -- A per-source value survives when the crosswalk can only say 'Other',
    -- so a clean source value is never downgraded; rows without a position
    -- (e.g. 2025 HubSpot archive, TS-without-position) keep the per-source
    -- value; remaining blanks fill with the crosswalk's 'Other'.
    coalesce(
        nullif(pos_ot.office_type, 'Other'),
        deduplicated.office_type,
        pos_ot.office_type
    ) as office_type,
    -- candidacy_result is the single column for the candidacy's FINAL outcome,
    -- populated only once that outcome is settled:
    -- 'Won'    - won the seat (won the race's final / deciding stage, including
    -- a decisive single-stage primary).
    -- 'Lost'   - eliminated: a decided loss at any stage (a loss never
    -- advances), or a terminal Withdrew / Not on Ballot.
    -- 'Runoff' - currently in a runoff that has not been called yet.
    -- NULL     - outcome not yet determined: won an earlier stage and advanced
    -- (e.g. won the primary, general pending), or the race structure
    -- is unknown. The "won the primary" detail lives in
    -- latest_stage_reached / latest_stage_result.
    -- Falls back to the provider-rolled value only for 2025 archive rows (the
    -- archive field is the authoritative historical outcome). For non-archive
    -- rows we do NOT trust the provider rollup: it can be a premature primary win
    -- (BallotReady rolls PRIMARY_WIN -> 'Won'), and a missing in-context stage
    -- often means the candidacy's own stage row was filtered out by the
    -- election/position context join rather than that no outcome exists. Asserting
    -- a final result from the rollup there reintroduces the exact over-count this
    -- model removes, so return NULL until in-context stage data proves finality.
    case
        when latest.latest_stage_reached is null
        then case when deduplicated.is_archive then deduplicated.candidacy_result end
        -- 2025 archive rows carry an authoritative historical result. Trust it
        -- (except the indeterminate 'Cannot Determine', which should read NULL)
        -- before the stage logic can null it out — the archive's candidacy_stage
        -- rows often have no decided result, which would otherwise fall through to
        -- a pending-stage or else-null branch. Archive rows whose provider value
        -- is NULL still fall through to the stage logic, so the ~1.9k archive
        -- outcomes recovered from matched DDHQ stages are preserved.
        when
            deduplicated.is_archive
            and deduplicated.candidacy_result is not null
            and deduplicated.candidacy_result <> 'Cannot Determine'
        then deduplicated.candidacy_result
        -- In a runoff (reached but uncalled, or the latest decided result sent
        -- the race to one): in progress, not a final outcome. Evaluated before
        -- the loss branch so a first-round result that advanced to a runoff is
        -- not mistaken for elimination. A pending runoff also wins over a
        -- decided earlier-stage "Won" (~19 contradictory rows): an undecided
        -- deeper stage means the seat is not settled.
        when
            latest.latest_stage_result is null
            and latest.latest_stage_reached in (
                'general runoff',
                'general special runoff',
                'primary runoff',
                'primary special runoff'
            )
        then 'Runoff'
        -- Reached a pending non-runoff general stage (result not yet posted): the
        -- seat is not settled regardless of any earlier decided stage. Evaluated
        -- before the decided-Runoff / loss / withdrew branches so a stale
        -- primary-cycle result does not pre-empt a candidacy that has advanced to
        -- the general (e.g. a top-two / nonpartisan primary where placing 2nd
        -- still advances, or a primary-cycle 'Runoff' since superseded).
        when
            latest.latest_stage_result is null
            and latest.latest_stage_reached in ('general', 'general special')
        then null
        when decided.decided_result = 'Runoff'
        then 'Runoff'
        -- A decided loss eliminates the candidacy at any stage; Withdrew / Not on
        -- Ballot are likewise terminal.
        when decided.decided_result = 'Lost'
        then 'Lost'
        when decided.decided_result in ('Withdrew', 'Not on Ballot')
        then decided.decided_result
        -- Won the seat. A win at the general cycle is the deciding outcome on
        -- its own (any general-runoff stage is a contingency this winner is not
        -- in — if they were, the pending-runoff branch above would have fired).
        -- A primary-cycle win counts as a seat win only when the primary IS the
        -- race's whole contest: race_max_stage_rank = 1, i.e. the primary is the
        -- deepest stage the race has. A primary *runoff* win (rank 2) must NOT
        -- shortcut to 'Won' even when it is the deepest loaded stage (race_max =
        -- 2), because a runoff by definition means the contest continued and a
        -- general almost always follows — the >= comparison alone would wrongly
        -- promote it. When the race structure is unknown (NULL race_max_stage_rank)
        -- a primary win stays NULL rather than claim an unconfirmed seat.
        when
            decided.decided_result = 'Won'
            and (
                decided.decided_stage in (
                    'general',
                    'general runoff',
                    'general special',
                    'general special runoff'
                )
                or (
                    decided.decided_stage_rank >= race.race_max_stage_rank
                    and race.race_max_stage_rank = 1
                )
            )
        then 'Won'
        -- Outcome not yet determined (won an earlier primary-cycle stage and
        -- advanced, reached a pending non-runoff stage, or no result captured):
        -- no final outcome.
        else null
    end as candidacy_result,
    case
        when
            latest.latest_stage_reached in (
                'general', 'general runoff', 'general special', 'general special runoff'
            )
        then latest.latest_stage_result
    end as general_election_result,
    latest.latest_stage_reached,
    latest.latest_stage_result,
    deduplicated.is_pledged,
    deduplicated.is_verified,
    deduplicated.verification_status_reason,
    deduplicated.is_partisan,
    deduplicated.primary_election_date,
    deduplicated.primary_runoff_election_date,
    deduplicated.general_election_date,
    deduplicated.general_runoff_election_date,
    deduplicated.br_position_database_id,
    deduplicated.viability_score,
    deduplicated.win_number,
    deduplicated.win_number_model,
    {{
        win_icp_date_gate(
            icp_attribute="icp.icp_office_win",
            primary_date="deduplicated.primary_election_date",
            primary_runoff_date="deduplicated.primary_runoff_election_date",
            general_date="deduplicated.general_election_date",
            general_runoff_date="deduplicated.general_runoff_election_date",
            effective_date="icp.icp_win_effective_date",
        )
    }} as is_win_icp,
    icp.icp_office_serve as is_serve_icp,
    {{
        win_icp_date_gate(
            icp_attribute="icp.icp_win_supersize",
            primary_date="deduplicated.primary_election_date",
            primary_runoff_date="deduplicated.primary_runoff_election_date",
            general_date="deduplicated.general_election_date",
            general_runoff_date="deduplicated.general_runoff_election_date",
            effective_date="icp.icp_win_effective_date",
        )
    }} as is_win_supersize_icp,
    deduplicated.score_viability_automated,
    deduplicated.source_systems,
    deduplicated.created_at,
    deduplicated.updated_at

from deduplicated
left join
    {{ ref("int__icp_offices") }} as icp
    on deduplicated.br_position_database_id = icp.br_database_position_id
left join
    {{ ref("int__civics_position_office_type") }} as pos_ot
    on deduplicated.br_position_database_id = pos_ot.br_position_database_id
left join
    latest_stage_per_candidacy as latest
    on deduplicated.gp_candidacy_id = latest.gp_candidacy_id
left join
    last_decided_stage_per_candidacy as decided
    on deduplicated.gp_candidacy_id = decided.gp_candidacy_id
left join race_context as race on deduplicated.gp_candidacy_id = race.gp_candidacy_id
left join candidacy_person as cp on cp.gp_candidacy_id = deduplicated.gp_candidacy_id
left join incumbency as inc on inc.gp_candidacy_id = deduplicated.gp_candidacy_id
left join
    {{ ref("candidacy_incumbency_overrides") }} as incumbency_override
    on incumbency_override.gp_candidacy_id = deduplicated.gp_candidacy_id
