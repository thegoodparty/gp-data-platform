{% macro dsar_identifier_types() %}
    {#- Only types a staging filter matches on. A type nothing filters would let a
        register row silently do nothing. lalvoterid is absent: L2 is out of scope. -#}
    {{
        return(
            [
                "email",
                "phone",
                "gp_api_user_id",
                "hs_contact_id",
                "br_person_id",
                "br_candidacy_id",
                "ddhq_candidate_id",
            ]
        )
    }}
{% endmacro %}


{% macro dsar_normalize(expression, identifier_type) %}
    {#- Applied to both sides of every register comparison. -#}
    {%- if identifier_type not in dsar_identifier_types() -%}
        {{
            exceptions.raise_compiler_error(
                "dsar_normalize: unknown identifier_type '"
                ~ identifier_type
                ~ "'. Allowed: "
                ~ dsar_identifier_types()
                | join(", ")
            )
        }}
    {%- endif -%}

    {%- if identifier_type == "email" -%} lower(trim({{ expression }}))
    {%- elif identifier_type == "phone" -%}
        regexp_replace({{ clean_phone_number(expression) }}, '^1([0-9]{10})$', '$1')
    {%- else -%} trim(cast({{ expression }} as string))
    {%- endif -%}
{% endmacro %}


{% macro dsar_not_suppressed(column_name, identifier_type) %}
    {#- Anti-join against the register; a null identifier passes. -#}
    not exists (
        select 1
        from {{ ref("stg_source_dsar__suppressed_identifiers") }} as register
        where
            register.identifier_type = '{{ identifier_type }}'
            and {{ dsar_normalize("register.identifier_value", identifier_type) }}
            = {{ dsar_normalize(column_name, identifier_type) }}
    )
{% endmacro %}


{% macro dsar_first_party_not_suppressed(
    id_column, id_type, email_column, phone_column
) %}
    {#- First-party rows carry the person's own contact fields, so those count too. -#}
    {{ dsar_not_suppressed(id_column, id_type) }}
    and {{ dsar_not_suppressed(email_column, "email") }}
    and {{ dsar_not_suppressed(phone_column, "phone") }}
{% endmacro %}


{% macro dsar_br_not_suppressed(person_id_column, candidacy_id_column) %}
    {#- Vendor civic rows match on ids only; their contact fields are the office's. -#}
    {{ dsar_not_suppressed(person_id_column, "br_person_id") }}
    and {{ dsar_not_suppressed(candidacy_id_column, "br_candidacy_id") }}
{% endmacro %}


{#-
    The lookups below wrap their source in a derived table with suppressed_* column
    names. Callers correlate unqualified outer columns in; a same-named inner column
    would shadow them and make the predicate a tautology.
-#}
{% macro dsar_not_suppressed_via_br_office_holder(office_holder_id_column) %}
    {#- TechSpeed's office_holder_id is BallotReady's. -#}
    not exists (
        select 1
        from
            (
                select try_cast(office_holder_id as int) as suppressed_office_holder_id
                from {{ ballotready_office_holders_both_layers() }}
                where not ({{ dsar_br_not_suppressed("candidate_id", "candidacy_id") }})
            ) as suppressed
        where
            suppressed.suppressed_office_holder_id
            = try_cast({{ office_holder_id_column }} as int)
    )
{% endmacro %}


{% macro dsar_br_candidacy_not_suppressed(candidacy_id_column) %}
    {#- For feeds keyed on a candidacy alone (stances, endorsements): its own id, or the
        person the candidacy landing says it belongs to. -#}
    {{ dsar_not_suppressed(candidacy_id_column, "br_candidacy_id") }}
    and not exists (
        select 1
        from
            (
                select requested_id as suppressed_candidacy_id
                from {{ source("airflow_source", "ballotready_candidacy_raw") }}
                where
                    payload is not null
                    and not (
                        {{
                            dsar_not_suppressed(
                                "get_json_object(payload, '$.candidate.databaseId')",
                                "br_person_id",
                            )
                        }}
                    )
            ) as suppressed
        where suppressed.suppressed_candidacy_id = {{ candidacy_id_column }}
    )
{% endmacro %}


{% macro dsar_not_suppressed_via_br_candidacy(
    race_id_column, first_name_column, cleaned_last_name_column
) %}
    {#- TechSpeed carries no person id; within a BallotReady race, a name is one candidacy. -#}
    not exists (
        select 1
        from
            (
                select
                    cast(race_id as string) as suppressed_race_id,
                    lower(trim(first_name)) as suppressed_first_name,
                    lower(
                        {{ clean_techspeed_last_name("last_name") }}
                    ) as suppressed_last_name
                from {{ ballotready_candidacies_both_layers() }}
                where
                    race_id is not null
                    and first_name is not null
                    and last_name is not null
                    and not (
                        {{ dsar_br_not_suppressed("candidate_id", "candidacy_id") }}
                    )
            ) as suppressed
        where
            suppressed.suppressed_race_id = cast({{ race_id_column }} as string)
            and suppressed.suppressed_first_name = lower(trim({{ first_name_column }}))
            and suppressed.suppressed_last_name
            = lower(trim({{ cleaned_last_name_column }}))
    )
{% endmacro %}


{% macro hubspot_contact_not_suppressed(contact_id_column) %}
    {#- For models that carry a contact id but not the contact's own fields. A contact
        missing from both producers passes; the caller's own hs_contact_id predicate
        covers that case.

        Reads the live feed and the archived copy, not int__hubspot_contacts_history.
        That table's DSAR post_hook deletes every row suppressed by id, email or phone,
        and it builds before this lookup runs, so a suppressed row is never there to be
        found and filtering on it would silently pass every email- or phone-suppressed
        contact. The feed and the copy keep their values.

        The copy was made after the erasures known at 2026-12-10 were removed, so a
        contact erased by email or phone before then and registered by no id is in
        neither side. The DSAR procedure registers the HubSpot contact id, and the
        caller's hs_contact_id predicate covers that. A suppression registered later
        matches the copy, whose row it did not remove.

        Residual: a contact created after 2026-11-17, suppressed only by email or
        phone and then deleted from HubSpot, is in neither feed. The DSAR procedure
        registers the HubSpot contact id, which the caller's hs_contact_id predicate
        covers. -#}
    not exists (
        select 1
        from
            (
                with
                    contacts as (
                        select cast(hs_object_id as string) as id, email, phone
                        from {{ source("lakeflow_source", "contacts") }}
                        union all
                        select
                            cast(id as string) as id,
                            get_json_object(properties, '$.email') as email,
                            get_json_object(properties, '$.phone') as phone
                        from
                            {{
                                source(
                                    "archives",
                                    "snapshot__hubspot_api_contacts_20261210",
                                )
                            }}
                        -- The archive keeps every version and the live parse reads one
                        -- row per contact, so this stays one row per id.
                        where dbt_valid_to is null
                    )
                select id as suppressed_contact_id
                from contacts
                where
                    not (
                        {{
                            dsar_first_party_not_suppressed(
                                "id",
                                "hs_contact_id",
                                "email",
                                "phone",
                            )
                        }}
                    )
            ) as suppressed
        where suppressed.suppressed_contact_id = {{ contact_id_column }}
    )
{% endmacro %}


{#-
    A DSAR sweep has to reach every row we hold, so these two relations name both layers: the
    frozen Airbyte tables and the loader's append-only landing. Only the columns the suppression
    predicates read are projected, so this stays cheap against a table that holds every vintage.
-#}
{% macro ballotready_candidacies_both_layers() %}
    {#- The S3 file layers plus the API landing, which holds every candidacy since the files
        stopped. Names come from the person landing, as the API candidacy carries only ids. -#}
    (
        select candidate_id, candidacy_id, race_id, first_name, last_name
        from {{ source("airbyte_source", "ballotready_s3_candidacies_v3") }}
        union all
        select candidate_id, candidacy_id, race_id, first_name, last_name
        from {{ source("ballotready", "candidacies_v3") }}
        union all
        select
            get_json_object(
                candidacy.payload, '$.candidate.databaseId'
            ) as candidate_id,
            cast(candidacy.requested_id as string) as candidacy_id,
            get_json_object(candidacy.payload, '$.race.databaseId') as race_id,
            get_json_object(person.payload, '$.firstName') as first_name,
            get_json_object(person.payload, '$.lastName') as last_name
        from {{ source("airflow_source", "ballotready_candidacy_raw") }} as candidacy
        left join
            {{ source("airflow_source", "ballotready_person_raw") }} as person
            on person.requested_id = cast(
                get_json_object(candidacy.payload, '$.candidate.databaseId') as bigint
            )
            and person.payload is not null
        where candidacy.payload is not null
    )
{% endmacro %}


{% macro ballotready_office_holders_both_layers() %}
    {#- The S3 file layers plus every API term with the candidacy that won it. The landing carries
        no candidacy, so the winning one is resolved here exactly as int__ballotready_api_office_holders
        resolves it: the person's latest general or runoff win for the position, on or before the
        term start, from the unsuppressed candidacy landing. -#}
    (
        select candidate_id, candidacy_id, office_holder_id
        from {{ source("airbyte_source", "ballotready_s3_office_holders_v3") }}
        union all
        select candidate_id, candidacy_id, office_holder_id
        from {{ source("ballotready", "office_holders_v3") }}
        union all
        select
            cast(term.person_id as string) as candidate_id,
            cast(won.candidacy_id as string) as candidacy_id,
            cast(term.office_holder_id as string) as office_holder_id
        from
            (
                select
                    requested_id as office_holder_id,
                    cast(
                        get_json_object(payload, '$.person.databaseId') as int
                    ) as person_id,
                    cast(
                        get_json_object(payload, '$.position.databaseId') as int
                    ) as position_id,
                    cast(get_json_object(payload, '$.startAt') as date) as start_at
                from {{ source("airflow_source", "ballotready_office_holder_raw") }}
                where payload is not null and requested_id <> 0
            ) as term
        left join
            (
                select
                    term_win.office_holder_id,
                    candidacy.requested_id as candidacy_id,
                    row_number() over (
                        partition by term_win.office_holder_id
                        order by election.election_day desc, candidacy.requested_id desc
                    ) as win_rank
                from
                    (
                        select
                            requested_id as office_holder_id,
                            cast(
                                get_json_object(payload, '$.person.databaseId') as int
                            ) as person_id,
                            cast(
                                get_json_object(payload, '$.position.databaseId') as int
                            ) as position_id,
                            cast(
                                get_json_object(payload, '$.startAt') as date
                            ) as start_at
                        from
                            {{
                                source(
                                    "airflow_source", "ballotready_office_holder_raw"
                                )
                            }}
                        where payload is not null and requested_id <> 0
                    ) as term_win
                inner join
                    {{ source("airflow_source", "ballotready_candidacy_raw") }}
                    as candidacy
                    on candidacy.payload is not null
                    and cast(
                        get_json_object(
                            candidacy.payload, '$.candidate.databaseId'
                        ) as int
                    )
                    = term_win.person_id
                    and cast(
                        get_json_object(
                            candidacy.payload, '$.position.databaseId'
                        ) as int
                    )
                    = term_win.position_id
                    and get_json_object(candidacy.payload, '$.result') = 'WON'
                inner join
                    {{
                        ref(
                            "stg_airbyte_source__ballotready_api_race_with_superseded"
                        )
                    }} as race
                    on race.database_id = cast(
                        get_json_object(candidacy.payload, '$.race.databaseId') as int
                    )
                    and not race.is_primary
                inner join
                    {{ ref("stg_airbyte_source__ballotready_api_election") }}
                    as election
                    on election.database_id = cast(
                        get_json_object(
                            candidacy.payload, '$.election.databaseId'
                        ) as int
                    )
                    and election.election_day
                    <= coalesce(term_win.start_at, current_date())
            ) as won
            on won.office_holder_id = term.office_holder_id
            and won.win_rank = 1
    )
{% endmacro %}
