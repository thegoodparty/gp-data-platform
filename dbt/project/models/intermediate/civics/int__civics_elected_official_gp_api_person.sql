-- Person-grain rollup of gp-api elected officials. One row per gp_api_user_id.
-- Adopts BR's gp_elected_official_id via the bridge for matched users (so
-- the mart's 3-way FOJ on gp_elected_official_id collapses correctly).
-- Unmatched users get a salted UUID specific to gp_api so they don't
-- accidentally collide with BR/TS canonical IDs.
--
-- hubspot_contact_id is renamed/cast in staging
-- (stg_airbyte_source__gp_api_db_user) per project convention.
with
    gp_api as (select * from {{ ref("int__civics_elected_official_gp_api") }}),

    -- Latest elected_office record per user
    latest_per_user as (
        select *
        from gp_api
        qualify
            row_number() over (
                partition by gp_api_user_id
                order by
                    created_at desc nulls last,
                    term_start_date desc nulls last,
                    gp_api_elected_office_id desc
            )
            = 1
    ),

    bridge as (select * from {{ ref("int__civics_elected_official_gp_api_bridge") }}),

    br_person as (
        select gp_elected_official_id, br_candidate_id, selected_br_office_holder_id
        from {{ ref("int__civics_elected_official_ballotready_person") }}
    ),

    -- HubSpot contact ID — column renamed/cast in staging per project convention
    raw_users as (
        select id as user_id, hubspot_contact_id, created_at
        from {{ ref("stg_airbyte_source__gp_api_db_user") }}
    ),

    -- One person can hold two different seats with two app accounts, and BR keys both
    -- seats to one candidate, so two gp_api users can reach one canonical. Exactly one
    -- adopts it: the user holding the BR person's selected (latest) term, then the
    -- oldest app account. The rest self-key below, mirroring the bridge's pass-2
    -- suppression.
    adopters as (
        select
            lpu.gp_api_user_id,
            br.gp_elected_official_id,
            row_number() over (
                partition by br.gp_elected_official_id
                order by
                    case
                        when brg.br_office_holder_id = br.selected_br_office_holder_id
                        then 0
                        else 1
                    end asc,
                    ru.created_at asc nulls last,
                    lpu.gp_api_user_id asc
            ) as adopter_rank
        from latest_per_user as lpu
        inner join
            bridge as brg on brg.gp_api_elected_office_id = lpu.gp_api_elected_office_id
        inner join br_person as br on br.br_candidate_id = brg.br_candidate_id
        left join raw_users as ru on ru.user_id = lpu.gp_api_user_id
    )

select
    -- Adopt BR canonical when the bridge resolves a match and this user won the
    -- adopter rank; otherwise self-key
    coalesce(
        case when adopted.adopter_rank = 1 then adopted.gp_elected_official_id end,
        {{
            generate_salted_uuid(
                fields=[
                    "'elected_official_gp_api_user'",
                    "cast(lpu.gp_api_user_id as string)",
                ]
            )
        }}
    ) as gp_elected_official_id,

    lpu.gp_api_user_id,

    -- Audit: which elected_office record won the rollup
    lpu.gp_api_elected_office_id as selected_gp_api_elected_office_id,
    lpu.gp_api_campaign_id as selected_gp_api_campaign_id,
    lpu.gp_api_organization_slug as selected_gp_api_organization_slug,

    -- Person attributes (latest record's snapshot)
    lpu.first_name,
    lpu.last_name,
    lpu.full_name,

    -- Contact (exposed on mart as gp_api_email / gp_api_phone)
    lpu.email,
    lpu.phone,

    -- Party (exposed on mart as gp_api_party_affiliation)
    lpu.party_affiliation as gp_api_party_affiliation,

    -- Office attributes
    lpu.candidate_office,
    lpu.office_level,
    lpu.office_type,
    lpu.state,
    lpu.term_start_date,  -- gp_api sworn_in_date

    -- HubSpot linkage
    ru.hubspot_contact_id,

    lpu.created_at,
    lpu.updated_at,

    -- Bridge match audit. A losing adopter carries none: it is keyed like an
    -- unmatched user, so the audit columns must not claim a bridge match.
    case
        when coalesce(adopted.adopter_rank, 1) = 1 then bridge.cluster_id
    end as er_cluster_id,
    case
        when coalesce(adopted.adopter_rank, 1) = 1 then bridge.br_office_holder_id
    end as bridge_br_office_holder_id,
    case
        when coalesce(adopted.adopter_rank, 1) = 1 then bridge.br_candidate_id
    end as bridge_br_candidate_id

from latest_per_user as lpu
left join bridge on bridge.gp_api_elected_office_id = lpu.gp_api_elected_office_id
left join raw_users as ru on ru.user_id = lpu.gp_api_user_id
left join adopters as adopted on adopted.gp_api_user_id = lpu.gp_api_user_id
