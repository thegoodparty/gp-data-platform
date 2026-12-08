-- Incremental key is contact_id alone (the output grain: ranked_matches keeps a
-- single row per contact_id). gp_candidacy_id is a hash of mutable contact
-- fields, so including it in the key would orphan the prior row -- leaving a
-- stale company_id-null row -- whenever a contact's identity changes, e.g. when
-- a company association enriches the contact.
{{
    config(
        materialized="incremental",
        unique_key="contact_id",
        on_schema_change="append_new_columns",
        auto_liquid_cluster=true,
    )
}}

with
    {% if is_incremental() %}
        -- A contact whose company set changed without `updated_at` moving is
        -- filtered out by the watermark alone, so the loader could land a correct
        -- list that this model never re-reads. Compared normalized, on the set
        -- rather than the array order, and a null on one side against a value on
        -- the other counts: a contact that gained its first link has an
        -- incremental row with no extra_companies and a source row that has one.
        changed_company_set as (
            select current_row.contact_id
            from {{ this }} as current_row
            inner join
                {{ ref("int__hubspot_contacts") }} as source_row
                on source_row.id = current_row.contact_id
            where
                array_sort(array_distinct(source_row.companies))
                <=> array_sort(array_distinct(current_row.extra_companies))
                = false
        ),
    {% endif %}

    contact_company_pairs as (
        -- HubSpot's real contact->company association, already synced as an
        -- array on the contact. Explode to one row per (contact, company);
        -- ranked_matches below collapses multi-company contacts back to one.
        select
            tbl_contacts.id as contact_id, explode(tbl_contacts.companies) as company_id
        from {{ ref("int__hubspot_contacts") }} as tbl_contacts
        where tbl_contacts.companies is not null
    ),
    joined_data as (
        select
            tbl_contacts.id as contact_id,
            -- Carry the association's company_id from the contact side, not the
            -- enrichment join: HubSpot can associate a company that never synced
            -- into the companies source, and sourcing from tbl_companies.id would
            -- null out (drop) that real association. Enrichment fields below stay
            -- null when the company row is absent, which is accurate.
            tbl_pairs.company_id as company_id,
            {{
                generate_salted_uuid(
                    fields=[
                        "tbl_contacts.first_name",
                        "tbl_contacts.last_name",
                        "tbl_contacts.state",
                        "tbl_contacts.party_affiliation",
                        "tbl_contacts.candidate_office",
                        "tbl_contacts.general_election_date",
                        "tbl_contacts.district",
                    ]
                )
            }} as gp_candidacy_id,
            coalesce(
                tbl_gp_db_campaign.data:name::string,
                tbl_contacts.full_name,
                tbl_companies.candidate_name
            ) as full_name,
            tbl_gp_db_campaign.data:name::string as full_name_gp_db,
            coalesce(
                tbl_contacts.first_name, tbl_gp_db_campaign.details:`firstName`::string
            ) as first_name,
            tbl_gp_db_campaign.details:`firstName`::string as first_name_gp_db,
            coalesce(
                tbl_contacts.last_name, tbl_gp_db_campaign.details:`lastName`::string
            ) as last_name,
            tbl_gp_db_campaign.details:`lastName`::string as last_name_gp_db,
            tbl_contacts.candidate_id_source as candidate_id_source,
            tbl_contacts.candidate_id_tier as candidate_id_tier,
            coalesce(
                tbl_gp_db_campaign.details:email::string,
                tbl_contacts.email,
                tbl_companies.candidate_email
            ) as email,
            tbl_gp_db_campaign.details:email::string as email_gp_db,
            coalesce(tbl_contacts.phone_number, tbl_companies.phone) as phone_number,
            coalesce(
                tbl_gp_db_campaign.details:website::string,
                tbl_contacts.website_url,
                tbl_companies.website
            ) as website_url,
            tbl_gp_db_campaign.details:website::string as website_url_gp_db,
            coalesce(
                tbl_gp_db_campaign.details:linkedin::string,
                tbl_contacts.linkedin_url,
                tbl_companies.linkedin_company_page
            ) as linkedin_url,
            tbl_gp_db_campaign.details:linkedin::string as linkedin_url_gp_db,
            coalesce(
                tbl_gp_db_campaign.details:twitter::string,
                tbl_contacts.twitter_handle,
                tbl_companies.twitter_handle
            ) as twitter_handle,
            tbl_gp_db_campaign.details:twitter::string as twitter_handle_gp_db,
            coalesce(
                tbl_gp_db_campaign.details:facebook::string,
                tbl_contacts.facebook_url,
                tbl_companies.facebook_url
            ) as facebook_url,
            tbl_gp_db_campaign.details:facebook::string as facebook_url_gp_db,
            coalesce(
                tbl_contacts.street_address, tbl_companies.address
            ) as street_address,
            coalesce(
                tbl_contacts.official_office_name, tbl_companies.official_office_name
            ) as official_office_name,
            coalesce(
                tbl_contacts.candidate_office, tbl_companies.candidate_office
            ) as candidate_office,
            coalesce(
                tbl_contacts.office_level, tbl_companies.office_level
            ) as office_level,
            coalesce(
                tbl_contacts.office_type, tbl_companies.office_type
            ) as office_type,
            coalesce(
                tbl_gp_db_campaign.details:party::string,
                tbl_contacts.party_affiliation,
                tbl_companies.candidate_party
            ) as party_affiliation,
            tbl_gp_db_campaign.details:party::string as party_affiliation_gp_db,
            coalesce(
                {{
                    cast_to_boolean(
                        "tbl_gp_db_campaign.details:`partisanType`::string",
                        ["partisan", "partisan for primary only"],
                        ["nonpartisan"],
                    )
                }},
                tbl_contacts.is_partisan,
                tbl_companies.is_partisan
            ) as is_partisan,
            tbl_gp_db_campaign.details:`partisanType`::string as is_partisan_gp_db,
            coalesce(
                tbl_gp_db_campaign.details:state::string,
                tbl_contacts.state,
                tbl_states_company.state_cleaned_postal_code,
                tbl_companies.state
            ) as state,
            tbl_gp_db_campaign.details:state::string as state_gp_db,
            coalesce(
                tbl_gp_db_campaign.details:city::string,
                tbl_contacts.city,
                tbl_companies.city
            ) as city,
            tbl_gp_db_campaign.details:city::string as city_gp_db,
            coalesce(
                tbl_gp_db_campaign.details:district::string,
                tbl_contacts.district,
                tbl_companies.candidate_district
            ) as district,
            tbl_gp_db_campaign.details:district::string as district_gp_db,
            coalesce(
                tbl_gp_db_campaign.details:`filingDeadline`::string,
                tbl_contacts.filing_deadline,
                tbl_companies.filing_deadline
            ) as filing_deadline,
            tbl_gp_db_campaign.details:`filingDeadline`::string
            as filing_deadline_gp_db,
            coalesce(
                try_cast(
                    tbl_gp_db_campaign.details:`primaryElectionDate`::string as date
                ),
                tbl_contacts.primary_election_date,
                tbl_companies.primary_date
            ) as primary_election_date,
            tbl_gp_db_campaign.details:`primaryElectionDate`::string
            as primary_election_date_gp_db,
            coalesce(
                try_cast(tbl_gp_db_campaign.details:`electionDate`::string as date),
                tbl_contacts.general_election_date,
                tbl_companies.election_date
            ) as general_election_date,
            tbl_gp_db_campaign.details:`electionDate`::string
            as general_election_date_gp_db,
            coalesce(
                tbl_contacts.runoff_election_date, tbl_companies.runoff_date
            ) as runoff_election_date,
            coalesce(
                tbl_contacts.is_incumbent, tbl_companies.is_incumbent
            ) as is_incumbent,
            coalesce(
                tbl_contacts.is_uncontested, tbl_companies.is_uncontested
            ) as is_uncontested,
            coalesce(
                tbl_contacts.number_of_opponents, tbl_companies.number_of_opponents
            ) as number_of_opponents,
            tbl_contacts.created_at,
            tbl_contacts.updated_at,
            coalesce(
                try_cast(tbl_gp_db_campaign.details:dob::string as date),
                tbl_contacts.birth_date
            ) as birth_date,
            tbl_gp_db_campaign.details:dob::string as birth_date_gp_db,
            coalesce(
                tbl_gp_db_campaign.details:instagram::string,
                tbl_contacts.instagram_handle
            ) as instagram_handle,
            tbl_gp_db_campaign.details:instagram::string as instagram_handle_gp_db,
            tbl_contacts.population as population,
            tbl_contacts.email_contacts as email_contacts,
            tbl_contacts.companies as extra_companies,
            coalesce(
                tbl_contacts.is_open_seat, tbl_companies.is_open_seat
            ) as is_open_seat,
            tbl_companies.general_election_result as candidacy_result,
            coalesce(
                tbl_contacts.verified_candidate_status,
                tbl_companies.verified_candidates
            ) as verified_candidate,
            coalesce(tbl_contacts.is_pledged, tbl_companies.is_pledged) as is_pledged,
            tbl_gp_db_campaign.id as product_campaign_id,

            -- assessments
            tbl_gp_db_ptv.data:`winNumber`::string as win_number,
            null::string as win_number_model,

            -- Matching logic
            case
                when lower(tbl_contacts.email) = lower(tbl_companies.candidate_email)
                then 1
                else 0
            end as email_match,

            case
                when
                    lower(trim(tbl_companies.candidate_name)) = lower(
                        trim(
                            concat(tbl_contacts.first_name, ' ', tbl_contacts.last_name)
                        )
                    )
                then 1
                else 0
            end as name_match

        from {{ ref("int__hubspot_contacts") }} as tbl_contacts
        left join
            contact_company_pairs as tbl_pairs on tbl_contacts.id = tbl_pairs.contact_id
        left join
            {{ ref("stg_airbyte_source__hubspot_api_companies") }} as tbl_companies
            on tbl_companies.id = tbl_pairs.company_id
        left join
            {{ ref("clean_states") }} as tbl_states_company
            on trim(upper(tbl_companies.state)) = tbl_states_company.state_raw
        left join
            {{ ref("stg_airbyte_source__gp_api_db_campaign") }} as tbl_gp_db_campaign
            on tbl_companies.id = tbl_gp_db_campaign.data:hubspotid::string
        left join
            {{ ref("stg_airbyte_source__gp_api_db_path_to_victory") }} as tbl_gp_db_ptv
            on tbl_gp_db_campaign.id = tbl_gp_db_ptv.campaign_id
        {% if is_incremental() %}
            where
                tbl_contacts.updated_at >= (select max(updated_at) from {{ this }})
                or tbl_contacts.id in (select contact_id from changed_company_set)
        {% endif %}
    ),
    ranked_matches as (
        select
            *,
            row_number() over (
                partition by contact_id
                order by email_match desc, name_match desc, updated_at desc
            ) as row_rank
        from joined_data
    )

select
    contact_id,
    company_id,
    gp_candidacy_id,
    extra_companies,
    full_name,
    full_name_gp_db,
    first_name,
    first_name_gp_db,
    last_name,
    last_name_gp_db,
    email,
    email_gp_db,
    candidate_id_source,
    candidate_id_tier,
    phone_number,
    website_url,
    website_url_gp_db,
    linkedin_url,
    linkedin_url_gp_db,
    twitter_handle,
    twitter_handle_gp_db,
    facebook_url,
    facebook_url_gp_db,
    street_address,
    official_office_name,
    candidate_office,
    office_level,
    office_type,
    party_affiliation,
    party_affiliation_gp_db,
    is_partisan,
    is_partisan_gp_db,
    state,
    state_gp_db,
    city,
    city_gp_db,
    district,
    district_gp_db,
    is_open_seat,
    candidacy_result,
    verified_candidate,
    is_pledged,
    filing_deadline,
    filing_deadline_gp_db,
    primary_election_date,
    primary_election_date_gp_db,
    general_election_date,
    general_election_date_gp_db,
    runoff_election_date,
    is_incumbent,
    is_uncontested,
    number_of_opponents,
    created_at,
    updated_at,
    birth_date,
    birth_date_gp_db,
    instagram_handle,
    instagram_handle_gp_db,
    population,
    email_contacts,
    email_match,
    name_match,
    win_number,
    win_number_model,
    product_campaign_id
-- One row per contact (best company match). Dedup to the candidacy grain
-- happens in the downstream candidacy/candidate marts, which each re-rank by
-- gp_candidacy_id; deduping here too would silently drop a contact whenever two
-- distinct contacts hash to the same gp_candidacy_id.
from ranked_matches
where row_rank = 1
