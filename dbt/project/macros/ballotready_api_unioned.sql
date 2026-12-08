{#-
    The BallotReady GraphQL streams Airbyte landed in airbyte_source.ballotready_api_*, frozen
    since 2026-11, unioned with the same objects landed by the extract_ballotready DAG. The newest
    copy of each object wins, so the staging models built on this keep reading one row per id in
    the Airbyte column shape and none of their downstream readers change.

    The landed side is projected into that shape here: every column the Airbyte stream wrote, under
    its name and type, read out of the payload. Nested objects come out of get_json_object as the
    same compact JSON text Airbyte stored, so the staging models' from_json calls read both sides.
    _airbyte_extracted_at carries the landing time on the landed side, which is what it meant on
    the frozen side: when we last fetched the object.
-#}
{% macro ballotready_api_unioned(stream) %}
    {#- Columns typed other than string in the frozen tables. Everything else is a string. -#}
    {% set typed = {
        "election": {
            "databaseId": "decimal(38,10)",
            "raceCount": "decimal(38,10)",
        },
        "mtfcc": {"databaseId": "decimal(38,10)"},
        "place": {
            "canVoteInPrimaryWhen18ByGeneral": "boolean",
            "databaseId": "decimal(38,10)",
            "dissolved": "boolean",
            "hasVoteByMail": "boolean",
            "isPrintingEnabled": "boolean",
            "isReceiverOfVoteByMailRequests": "boolean",
        },
        "position": {
            "appointed": "boolean",
            "databaseId": "decimal(38,10)",
            "hasMajorityVotePrimary": "boolean",
            "hasPrimary": "boolean",
            "hasRankedChoiceGeneral": "boolean",
            "hasRankedChoicePrimary": "boolean",
            "hasUnknownBoundaries": "boolean",
            "judicial": "boolean",
            "maximumFilingFee": "decimal(38,10)",
            "minimumAge": "decimal(38,10)",
            "mustBeRegisteredVoter": "boolean",
            "mustBeResident": "boolean",
            "mustHaveProfessionalExperience": "boolean",
            "rankedChoiceMaxVotesGeneral": "decimal(38,10)",
            "rankedChoiceMaxVotesPrimary": "decimal(38,10)",
            "retention": "boolean",
            "rowOrder": "decimal(38,10)",
            "seats": "decimal(38,10)",
            "selectionsAllowed": "decimal(38,10)",
            "staggeredTerm": "boolean",
            "tier": "decimal(38,10)",
        },
        "position_to_place": {"databaseId": "decimal(38,10)"},
        "race": {
            "databaseId": "decimal(38,10)",
            "isDisabled": "boolean",
            "isPartisan": "boolean",
            "isPrimary": "boolean",
            "isRecall": "boolean",
            "isRunoff": "boolean",
            "isUnexpired": "boolean",
            "seats": "decimal(38,10)",
        },
    }[stream] %}
    {% set cols = {
        "election": (
            "candidateInformationPublishedAt createdAt databaseId defaultTimeZone electionDay id "
            "milestones name originalElectionDate raceCount slug state timezone updatedAt "
            "vipElections votingInformationPublishedAt"
        ).split(),
        "mtfcc": "databaseId id mtfcc name".split(),
        "place": (
            "addresses canVoteInPrimaryWhen18ByGeneral contacts createdAt databaseId dissolved "
            "forms geoId hasVoteByMail id isPrintingEnabled isReceiverOfVoteByMailRequests mtfcc "
            "name primaryType registrationOptions slug state timezone updatedAt urls"
        ).split(),
        "position": (
            "appointed createdAt databaseId description electionFrequencies "
            "eligibilityRequirements employmentType filingAddress filingPhone filingRequirements "
            "geoId hasMajorityVotePrimary hasPrimary hasRankedChoiceGeneral hasRankedChoicePrimary "
            "hasUnknownBoundaries id issues judicial level maximumFilingFee minimumAge mtfcc "
            "mustBeRegisteredVoter mustBeResident mustHaveProfessionalExperience name "
            "normalizedPosition paperworkInstructions partisanType rankedChoiceMaxVotesGeneral "
            "rankedChoiceMaxVotesPrimary retention rowOrder runningMateStyle salary seats "
            "selectionsAllowed slug staggeredTerm state subAreaName subAreaValue tier updatedAt"
        ).split(),
        "position_to_place": "createdAt databaseId id places updatedAt".split(),
        "race": (
            "candidacies createdAt databaseId election filingPeriods id isDisabled isPartisan "
            "isPrimary isRecall isRunoff isUnexpired position seats updatedAt"
        ).split(),
    }[stream] %}

    frozen as (
        select
            {% for c in cols %} {{ c }}, {% endfor %}
            _airbyte_raw_id,
            _airbyte_extracted_at,
            _airbyte_meta,
            _airbyte_generation_id
        from {{ source("airbyte_source", "ballotready_api_" ~ stream) }}
    ),
    {#- The DAG creates its landing table on its first run, which can follow this model's first
        build: dbt and the DAG deploy separately. Until the table exists these models read the
        frozen side alone, exactly as before. Checked only at execution, because compile-time
        relation lookups are not available while parsing. -#}
    {% set landed_source = source("airflow_source", "ballotready_" ~ stream ~ "_raw") %}
    {% set has_landed = (
        execute
        and adapter.get_relation(
            database=landed_source.database,
            schema=landed_source.schema,
            identifier=landed_source.identifier,
        )
        is not none
    ) %}
    {% if has_landed %}
        landed_current as (
            -- The newest landing per object, by the same rule br_current_rows applies.
            select *
            from {{ landed_source }}
            where payload is not null
            qualify
                row_number() over (
                    partition by requested_id order by loaded_at desc, dag_run_id desc
                )
                = 1
        ),
        landed as (
            select
                {% for c in cols %}
                    {% if c in typed %}
                        cast(
                            get_json_object(payload, '$.{{ c }}') as {{ typed[c] }}
                        ) as {{ c }},
                    {% else %} get_json_object(payload, '$.{{ c }}') as {{ c }},
                    {% endif %}
                {% endfor %}
                cast(null as string) as _airbyte_raw_id,
                loaded_at as _airbyte_extracted_at,
                '{"sync_id":null,"changes":[]}' as _airbyte_meta,
                cast(0 as bigint) as _airbyte_generation_id
            from landed_current
        ),
        unified as (
            select *, 1 as _layer_rank
            from landed
            union all
            select *, 2 as _layer_rank
            from frozen
        ),
        source as (
            select * except (_layer_rank)
            from unified
            -- Landed beats frozen: everything landed was fetched after the freeze.
            qualify
                row_number() over (
                    partition by databaseid
                    order by _layer_rank asc, _airbyte_extracted_at desc
                )
                = 1
        ),
    {% else %} source as (select * from frozen),
    {% endif %}
{%- endmacro %}  {#- The trailing comma above is for the caller, which appends its own CTE. -#}
