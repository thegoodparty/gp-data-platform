with

    airbyte_positions as (

        select * from {{ source("airbyte_source", "ballotready_api_position") }}

    ),

    -- Positions the positions query no longer returns but gp-api organizations
    -- still point at, fetched one by one with nodes(ids:). See the seed's
    -- description. A position the connector returns again wins over its seed row.
    backfilled_positions as (

        select
            cast(null as string) as _airbyte_raw_id,
            cast(null as timestamp) as _airbyte_extracted_at,
            cast(null as string) as _airbyte_meta,
            cast(null as bigint) as _airbyte_generation_id,
            backfill.id,
            backfill.name,
            backfill.slug,
            backfill.tier,
            backfill.geoid,
            backfill.level,
            backfill.mtfcc,
            backfill.seats,
            backfill.state,
            backfill.issues,
            backfill.salary,
            backfill.judicial,
            backfill.roworder,
            backfill.appointed,
            backfill.createdat,
            backfill.retention,
            backfill.updatedat,
            backfill.databaseid,
            backfill.hasprimary,
            backfill.minimumage,
            backfill.description,
            backfill.filingphone,
            backfill.subareaname,
            backfill.partisantype,
            backfill.subareavalue,
            backfill.filingaddress,
            backfill.staggeredterm,
            backfill.employmenttype,
            backfill.mustberesident,
            backfill.maximumfilingfee,
            backfill.runningmatestyle,
            backfill.selectionsallowed,
            backfill.filingrequirements,
            backfill.normalizedposition,
            backfill.electionfrequencies,
            backfill.hasunknownboundaries,
            backfill.mustberegisteredvoter,
            backfill.paperworkinstructions,
            backfill.hasmajorityvoteprimary,
            backfill.hasrankedchoicegeneral,
            backfill.hasrankedchoiceprimary,
            backfill.eligibilityrequirements,
            backfill.rankedchoicemaxvotesgeneral,
            backfill.rankedchoicemaxvotesprimary,
            backfill.musthaveprofessionalexperience
        from {{ ref("ballotready_api_position_backfill") }} as backfill
        where
            backfill.databaseid not in (
                select cast(databaseid as int)
                from airbyte_positions
                where databaseid is not null
            )

    ),

    -- Column lists are explicit on both sides: union all matches by position.
    frozen_and_backfilled as (

        select
            _airbyte_raw_id,
            _airbyte_extracted_at,
            _airbyte_meta,
            _airbyte_generation_id,
            id,
            name,
            slug,
            tier,
            geoid,
            level,
            mtfcc,
            seats,
            state,
            issues,
            salary,
            judicial,
            roworder,
            appointed,
            createdat,
            retention,
            updatedat,
            databaseid,
            hasprimary,
            minimumage,
            description,
            filingphone,
            subareaname,
            partisantype,
            subareavalue,
            filingaddress,
            staggeredterm,
            employmenttype,
            mustberesident,
            maximumfilingfee,
            runningmatestyle,
            selectionsallowed,
            filingrequirements,
            normalizedposition,
            electionfrequencies,
            hasunknownboundaries,
            mustberegisteredvoter,
            paperworkinstructions,
            hasmajorityvoteprimary,
            hasrankedchoicegeneral,
            hasrankedchoiceprimary,
            eligibilityrequirements,
            rankedchoicemaxvotesgeneral,
            rankedchoicemaxvotesprimary,
            musthaveprofessionalexperience
        from airbyte_positions
        union all
        select
            _airbyte_raw_id,
            _airbyte_extracted_at,
            _airbyte_meta,
            _airbyte_generation_id,
            id,
            name,
            slug,
            tier,
            geoid,
            level,
            mtfcc,
            seats,
            state,
            issues,
            salary,
            judicial,
            roworder,
            appointed,
            createdat,
            retention,
            updatedat,
            databaseid,
            hasprimary,
            minimumage,
            description,
            filingphone,
            subareaname,
            partisantype,
            subareavalue,
            filingaddress,
            staggeredterm,
            employmenttype,
            mustberesident,
            maximumfilingfee,
            runningmatestyle,
            selectionsallowed,
            filingrequirements,
            normalizedposition,
            electionfrequencies,
            hasunknownboundaries,
            mustberegisteredvoter,
            paperworkinstructions,
            hasmajorityvoteprimary,
            hasrankedchoicegeneral,
            hasrankedchoiceprimary,
            eligibilityrequirements,
            rankedchoicemaxvotesgeneral,
            rankedchoicemaxvotesprimary,
            musthaveprofessionalexperience
        from backfilled_positions

    ),

    -- The extract_ballotready landings win over both, as for every other api stream.
    {{ ballotready_api_unioned("position", frozen_relation="frozen_and_backfilled") }}

    renamed as (

        select
            _airbyte_raw_id,
            _airbyte_extracted_at,
            _airbyte_meta,
            _airbyte_generation_id,
            id,
            name,
            slug,
            cast(tier as int) as tier,
            cast(geoid as string) as geo_id,
            level,
            mtfcc,
            cast(seats as int) as seats,
            state,
            from_json(issues, 'ARRAY<STRUCT<databaseId:INT, id:STRING>>') as issues,
            salary,
            {{ cast_to_boolean("judicial") }} as is_judicial,
            cast(roworder as int) as row_order,
            {{ cast_to_boolean("appointed") }} as is_appointed,
            to_timestamp(createdat) as created_at,
            {{ cast_to_boolean("retention") }} as is_retention,
            to_timestamp(updatedat) as updated_at,
            cast(databaseid as int) as database_id,
            {{ cast_to_boolean("hasprimary") }} as has_primary,
            cast(minimumage as float) as minimum_age,
            description,
            filingphone as filing_phone,
            subareaname as sub_area_name,
            {{ cast_to_boolean("partisantype", ["partisan"], ["nonpartisan"]) }}
            as is_partisan,
            partisantype as partisan_type,
            cast(subareavalue as string) as sub_area_value,
            filingaddress as filing_address,
            {{ cast_to_boolean("staggeredterm") }} as is_staggered_term,
            employmenttype as employment_type,
            {{ cast_to_boolean("mustberesident") }} as must_be_resident,
            cast(maximumfilingfee as int) as maximum_filing_fee,
            runningmatestyle as running_matrix_style,
            cast(selectionsallowed as int) as selections_allowed,
            filingrequirements as filing_requirements,
            from_json(
                normalizedposition, 'STRUCT<databaseId:INT, id:STRING>'
            ) as normalized_position,
            from_json(
                electionfrequencies, 'ARRAY<STRUCT<databaseId:INT, id:STRING>>'
            ) as election_frequencies,
            {{ cast_to_boolean("hasunknownboundaries") }} as has_unknown_boundaries,
            {{ cast_to_boolean("mustberegisteredvoter") }} as must_be_registered_voter,
            paperworkinstructions as paperwork_instructions,
            {{ cast_to_boolean("hasmajorityvoteprimary") }}
            as has_majority_vote_primary,
            {{ cast_to_boolean("hasrankedchoicegeneral") }}
            as has_ranked_choice_general,
            {{ cast_to_boolean("hasrankedchoiceprimary") }}
            as has_ranked_choice_primary,
            eligibilityrequirements as eligibility_requirements,
            cast(rankedchoicemaxvotesgeneral as int) as ranked_choice_max_votes_general,
            cast(rankedchoicemaxvotesprimary as int) as ranked_choice_max_votes_primary,
            {{ cast_to_boolean("musthaveprofessionalexperience") }}
            as must_have_professional_experience

        from source

    )

select *
from renamed
