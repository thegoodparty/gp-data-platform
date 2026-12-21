-- Civics mart candidate table.
-- 2025 HubSpot archive UNION 2026+ 4-way FOJ over BR + TS + DDHQ + gp_api,
-- joined on gp_candidate_id. On 2026+ rows gp_candidate_id IS the person id
-- (kept as an alias of gp_person_id; dropping the alias outright is a merge
-- review call), so the FOJ merges by person; archive rows keep HubSpot-derived
-- ids. Per-column precedence rules: see m_civics.yaml.
{%- set gp_api_wins_cols = [
    "hubspot_contact_id",
    "first_name",
    "last_name",
    "full_name",
    "state",
    "email",
    "created_at",
    "updated_at",
] -%}
{%- set br_then_ts_cols = [
    "candidate_id_tier",
    "street_address",
    "website_url",
    "linkedin_url",
    "twitter_handle",
    "instagram_handle",
] -%}
{# Subset of gp_api_wins_cols that DDHQ also supplies. The loop adds DDHQ
   to the coalesce chain only for cols listed here; cols in gp_api_wins_cols
   but NOT here render a 3-way coalesce(gp_api, br, ts) instead. state is
   sourced as state_postal_code (2-letter) to match BR/TS convention; the
   DDHQ int model exposes state as the full name. #}
{%- set ddhq_fallback_cols = [
    "first_name",
    "last_name",
    "full_name",
    "state",
    "created_at",
    "updated_at",
] %}
{# TS-wins columns: TS-leading then BR fallback for non-gp_api columns. #}
{%- set ts_wins_cols = ["birth_date", "facebook_url"] %}

with
    archive_2025 as (
        select
            gp_candidate_id,
            -- Column order must match merged_since_2026 (prod_db_user_id,
            -- gp_api_wins_cols loop order, br_then_ts_cols loop order,
            -- ts_wins_cols, phone_number, source_systems)
            prod_db_user_id,
            hubspot_contact_id,
            first_name,
            last_name,
            full_name,
            state,
            email,
            created_at,
            updated_at,
            candidate_id_tier,
            street_address,
            website_url,
            linkedin_url,
            twitter_handle,
            instagram_handle,
            case
                when
                    coalesce(
                        try_to_date(birth_date), try_to_date(birth_date, 'M/d/yyyy')
                    )
                    between date '1900-01-01' and current_date()
                then
                    coalesce(
                        try_to_date(birth_date), try_to_date(birth_date, 'M/d/yyyy')
                    )
            end as birth_date,
            facebook_url,
            phone_number,
            -- 2025 HubSpot archive has no BR typed URLs.
            cast(null as array<struct<type:string, url:string>>) as urls,
            -- 'gp_api' when the archive linked a GoodParty app user (by HubSpot
            -- contact id), so the tag means the same thing on both sides of
            -- the union.
            array_compact(
                array(
                    'hubspot',
                    case when has_ddhq_match then 'ddhq' end,
                    case when prod_db_user_id is not null then 'gp_api' end
                )
            ) as source_systems
        from {{ ref("int__civics_candidate_2025") }}
    ),

    -- DDHQ projected into mart-row schema. The mart's `state` column
    -- carries 2-letter postal codes (BR/TS/gp_api convention) — pull DDHQ's
    -- state_postal_code through, not its `state` (human-readable).
    ddhq as (
        select
            gp_candidate_id,
            first_name,
            last_name,
            full_name,
            state_postal_code as state,
            created_at,
            updated_at
        from {{ ref("int__civics_candidate_ddhq") }}
    ),

    -- All four provider int models emit the person id as gp_candidate_id,
    -- so a 4-way full outer join on gp_candidate_id auto-merges matched
    -- quadruples. Unmatched rows on any side pass through with NULLs on
    -- absent providers.
    merged_since_2026 as (
        select
            coalesce(
                gp_api.gp_candidate_id,
                br.gp_candidate_id,
                ts.gp_candidate_id,
                ddhq.gp_candidate_id
            ) as gp_candidate_id,
            coalesce(
                gp_api.prod_db_user_id, br.prod_db_user_id, ts.prod_db_user_id
            ) as prod_db_user_id,
            {% for col in gp_api_wins_cols %}
                {% if col in ddhq_fallback_cols %}
                    coalesce(
                        gp_api.{{ col }}, br.{{ col }}, ts.{{ col }}, ddhq.{{ col }}
                    ) as {{ col }},
                {% else %}
                    coalesce(gp_api.{{ col }}, br.{{ col }}, ts.{{ col }}) as {{ col }},
                {% endif %}
            {% endfor %}
            {% for col in br_then_ts_cols %}
                coalesce(br.{{ col }}, ts.{{ col }}) as {{ col }},
            {% endfor %}
            {% for col in ts_wins_cols %}
                {% if col == "birth_date" %}
                    coalesce(
                        ts.birth_date,
                        case
                            when
                                br.birth_date
                                between date '1900-01-01' and current_date()
                            then br.birth_date
                        end
                    ) as birth_date,
                {% else %} coalesce(ts.{{ col }}, br.{{ col }}) as {{ col }},
                {% endif %}
            {% endfor %}
            -- phone_number: gp_api > TS > BR > DDHQ. DDHQ never carries phone,
            -- so omit it (would always be null on the right of the chain).
            coalesce(
                gp_api.phone_number, ts.phone_number, br.phone_number
            ) as phone_number,
            -- Typed BR URL array (BR is the only source that carries it).
            br.urls,
            array_compact(
                array(
                    case when br.gp_candidate_id is not null then 'ballotready' end,
                    case when ts.gp_candidate_id is not null then 'techspeed' end,
                    case when ddhq.gp_candidate_id is not null then 'ddhq' end,
                    case when gp_api.gp_candidate_id is not null then 'gp_api' end
                )
            ) as source_systems
        from {{ ref("int__civics_candidate_ballotready") }} as br
        full outer join
            {{ ref("int__civics_candidate_techspeed") }} as ts
            on br.gp_candidate_id = ts.gp_candidate_id
        full outer join
            ddhq
            on coalesce(br.gp_candidate_id, ts.gp_candidate_id) = ddhq.gp_candidate_id
        full outer join
            {{ ref("int__civics_candidate_gp_api") }} as gp_api
            on coalesce(br.gp_candidate_id, ts.gp_candidate_id, ddhq.gp_candidate_id)
            = gp_api.gp_candidate_id
    ),

    combined as (
        select *
        from archive_2025
        union all
        select *
        from merged_since_2026
    ),

    deduplicated as (
        select *
        from combined
        qualify
            row_number() over (partition by gp_candidate_id order by updated_at desc)
            = 1
    ),

    person_ids as (
        select record_key, gp_person_id
        from {{ ref("int__civics_person_canonical_ids") }}
    ),

    -- Rollup of the person resolved on the candidate's candidacies (covers the
    -- BR / DDHQ / TS grains). One person per candidate by construction.
    candidacy_person as (
        select gp_candidate_id, min(gp_person_id) as gp_person_id
        from {{ ref("candidacy") }}
        where gp_person_id is not null
        group by gp_candidate_id
    )

select
    deduplicated.gp_candidate_id,
    -- gp_person_id: min over the person reached by HubSpot contact,
    -- prod_db user, and the candidate's candidacies.
    least(hp.gp_person_id, gpp.gp_person_id, cp.gp_person_id) as gp_person_id,
    hubspot_contact_id,
    prod_db_user_id,
    candidate_id_tier,
    first_name,
    last_name,
    full_name,
    birth_date,
    state,
    email,
    phone_number,
    street_address,
    website_url,
    linkedin_url,
    twitter_handle,
    facebook_url,
    instagram_handle,
    urls,
    source_systems,
    created_at,
    updated_at

from deduplicated
left join
    person_ids as hp
    on hp.record_key = 'hubspot|' || cast(deduplicated.hubspot_contact_id as string)
left join
    person_ids as gpp
    on gpp.record_key = 'gp_api|' || cast(deduplicated.prod_db_user_id as string)
left join candidacy_person as cp on cp.gp_candidate_id = deduplicated.gp_candidate_id
