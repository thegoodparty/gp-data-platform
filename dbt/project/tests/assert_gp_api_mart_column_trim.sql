-- Check the columns nearest the trim without scanning people rows. Check both
-- marts because the commercial-only tail can reintroduce a retired name.
-- depends_on: {{ ref("gp_api_voters") }}
-- depends_on: {{ ref("gp_api_constituents") }}
{% set required = [
    "id",
    "LALVOTERID",
    "State",
    "Residence_Addresses_State",
    "Active",
    "CalculatedRegDate",
    "StateVoterID",
    "EthnicGroups_EthnicGroup1Desc",
    "Mailing_Addresses_DPBC",
    "Mailing_Addresses_CheckDigit",
    "SequenceOddEven",
    "SequenceZigZag",
    "AnyElection_2021",
    "AnyElection_2023",
    "AnyElection_2025",
    "General_2020",
    "General_2022",
    "General_2024",
    "General_2026",
    "Primary_2020",
    "Primary_2022",
    "Primary_2024",
    "Primary_2026",
    "PresidentialPrimary_2020",
    "PresidentialPrimary_2024",
    "Census_Block_Group_Geoid",
    "County",
    "Precinct",
] %}
{% set retired = [
    "CountyEthnic_Description",
    "CountyEthnic_LALEthnicCode",
    "CountyVoterID",
    "Mailing_Addresses_CassErrStatCode",
    "MovedFrom_Date",
    "MovedFrom_Party_Description",
    "MovedFrom_State",
    "OfficialRegDate",
    "Voter_Status_UpdatedAt",
    "AnyElection_2017",
    "AnyElection_2019",
    "General_2016",
    "General_2018",
    "OtherElection_2016",
    "OtherElection_2018",
    "OtherElection_2020",
    "OtherElection_2022",
    "OtherElection_2024",
    "OtherElection_2026",
    "PresidentialPrimary_2016",
    "Primary_2016",
    "Primary_2018",
    "AddressDistricts_Change_Changed_CD",
    "AddressDistricts_Change_Changed_County",
    "AddressDistricts_Change_Changed_HD",
    "AddressDistricts_Change_Changed_LD",
    "AddressDistricts_Change_Changed_SD",
    "Democratic_Convention_Member",
    "Democratic_Zone",
    "Republican_Area",
    "Republican_Convention_Member",
] %}

{% set failures = [] %}
{% if execute %}
    {% for model, extra in {
        "gp_api_voters": [],
        "gp_api_constituents": [
            "Registered_Voter",
            "District_Source",
            "individual_id",
        ],
    }.items() %}
        {% set present = (
            adapter.get_columns_in_relation(ref(model))
            | map(attribute="name")
            | map("lower")
            | list
        ) %}
        {% for column in required + extra if column | lower not in present %}
            {% do failures.append((model, column, "missing")) %}
        {% endfor %}
        {% for column in retired if column | lower in present %}
            {% do failures.append((model, column, "retired")) %}
        {% endfor %}
    {% endfor %}
{% endif %}

{% if failures %}
    select model_name, column_name, reason
    from
    values
        {% for model, column, reason in failures %}
            ('{{ model }}', '{{ column }}', '{{ reason }}')
            {%- if not loop.last %},{% endif %}
        {% endfor %}
        as t(model_name, column_name, reason)
{% else %}
    select
        cast(null as string) as model_name,
        cast(null as string) as column_name,
        cast(null as string) as reason
    where false
{% endif %}
