{#-
    The frozen Airbyte airbyte_source.ballotready_api_* rows unioned with the extract_ballotready
    landings, projected into the Airbyte column shape, newest copy per id. Downstream sees no change.
-#}
{% macro ballotready_api_unioned(stream, frozen_relation=none) %}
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
        {# A caller can widen the frozen side, as position does with its backfill seed. #}
        from
            {{
                (
                    frozen_relation
                    if frozen_relation is not none
                    else source("airbyte_source", "ballotready_api_" ~ stream)
                )
            }}
    ),
    {#- Frozen side alone until the DAG has created its landing table; they deploy separately. -#}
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
    {#- Re-listed whole, so once a listing completes it is the full set and anything missing from
        it was deleted upstream, as Airbyte's overwrite sync used to reflect. -#}
    {% set whole_listed = stream in ["place", "mtfcc"] %}
    {% if has_landed %}
        {% if whole_listed %}
            last_complete as (
                -- The completion marker extract_list lands after every pass pages to
                -- the end.
                select max(extracted_at) as extracted_at
                from {{ landed_source }}
                where requested_id = 0 and payload is null
            ),
        {% endif %}
        landed_current as (
            -- The newest landing per object, by the same rule br_current_rows applies.
            select raw.*
            from {{ landed_source }} as raw
            {% if whole_listed %} cross join last_complete {% endif %}
            where
                raw.payload is not null
                {% if whole_listed %}
                    and (
                        last_complete.extracted_at is null
                        or raw.extracted_at = last_complete.extracted_at
                    )
                {% endif %}
            qualify
                row_number() over (
                    partition by raw.requested_id
                    order by
                        raw.loaded_at desc,
                        raw.dag_run_id desc,
                        raw.source_changed_at desc nulls last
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
            select frozen.*, 2 as _layer_rank
            from frozen
            {% if whole_listed %}
                cross join last_complete where last_complete.extracted_at is null
            {% endif %}
        ),
        source as (
            select * except (_layer_rank)
            from unified
            -- Landed beats frozen: everything landed was fetched after the freeze.
            qualify
                row_number() over (
                    partition by databaseid
                    order by
                        _layer_rank asc,
                        _airbyte_extracted_at desc,
                        {% if "updatedAt" in cols %}
                            updatedat desc nulls last,
                        {% endif %} _airbyte_raw_id desc nulls last
                )
                = 1
        ),
    {% else %}
        source as (
            select *
            from frozen
            qualify
                row_number() over (
                    partition by databaseid
                    order by
                        _airbyte_extracted_at desc,
                        {% if "updatedAt" in cols %} updatedat desc nulls last,
                        {% endif %} _airbyte_raw_id desc nulls last
                )
                = 1
        ),
    {% endif %}
{%- endmacro %}  {#- The trailing comma above is for the caller, which appends its own CTE. -#}
