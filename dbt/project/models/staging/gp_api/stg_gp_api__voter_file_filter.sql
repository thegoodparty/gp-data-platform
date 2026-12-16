{#- Age has two band sets that never share an audience, so it gets its own rule
    below. The newer set adds an unknown option; the older one had none. -#}
{% set age_bands = {
    "old": ["age_18_25", "age_25_35", "age_35_50", "age_50_plus"],
    "new": [
        "age_18_24",
        "age_25_34",
        "age_35_49",
        "age_50_64",
        "age_65_plus",
    ],
} %}
{% set families = {
    "gender": ["gender_male", "gender_female", "gender_unknown"],
    "homeowner": [
        "homeowner_yes",
        "homeowner_likely",
        "homeowner_no",
        "homeowner_unknown",
    ],
    "education": [
        "education_none",
        "education_high_school_diploma",
        "education_technical_school",
        "education_some_college",
        "education_college_degree",
        "education_graduate_degree",
        "education_unknown",
    ],
    "children": [
        "has_children_yes",
        "has_children_no",
        "has_children_unknown",
    ],
    "marital": [
        "married",
        "single",
        "likely_married",
        "likely_single",
        "marital_unknown",
    ],
    "ethnicity": [
        "ethnicity_african_american",
        "ethnicity_asian",
        "ethnicity_european",
        "ethnicity_hispanic",
        "ethnicity_other",
        "ethnicity_unknown",
    ],
    "veteran": ["veteran_yes", "veteran_unknown"],
    "business_owner": ["business_owner_yes", "business_owner_unknown"],
} %}
{#- A family narrows the audience only when some but not all of its options
    are ticked. Age has two band sets; the newer one adds an unknown option. -#}
{%- set sums = {} -%}
{%- for name, cols in (
    families.items()
    | list
    + [
        ("age_new", age_bands["new"]),
        ("age_new_unknown", age_bands["new"] + ["age_unknown"]),
        ("age_old", age_bands["old"]),
    ]
) -%}
    {%- set terms = [] -%}
    {%- for col in cols -%}
        {%- do terms.append("coalesce(" ~ col ~ ", false)::int") -%}
    {%- endfor -%}
    {%- do sums.update({name: "(" ~ terms | join(" + ") ~ ")"}) -%}
{%- endfor -%}
{%- set flags = {
    "age": "case when "
    ~ sums["age_new"]
    ~ " > 0 then "
    ~ sums["age_new_unknown"]
    ~ " between 1 and 5 else "
    ~ sums["age_old"]
    ~ " between 1 and 3 end",
    "income": "coalesce(size(from_json(income_ranges, 'array<string>')), 0) between 1 and 8",
    "language": "coalesce(size(from_json(language_codes, 'array<string>')), 0) between 1 and 3",
} -%}
{%- for family, cols in families.items() -%}
    {%- do flags.update(
        {family: sums[family] ~ " between 1 and " ~ (cols | length - 1)}
    ) -%}
{%- endfor -%}
select
    id as voter_file_filter_id,
    name as filter_name,
    created_at::timestamp_ntz as created_at,
    updated_at::timestamp_ntz as updated_at,
    first_used_for_outreach_at::timestamp_ntz as first_used_for_outreach_at,
    recommended_intent,
    coalesce(recommended_modified, false) as is_recommended_modified,
    coalesce(civic_panel_member, false) as is_civic_panel_member,
    {%- for family, expr in flags.items() %}
        coalesce({{ expr }}, false) as has_{{ family }}_filter,
    {%- endfor %}
    {% for family, expr in flags.items() -%}
        coalesce({{ expr }}, false)::int{{ " +" if not loop.last }}
    {% endfor -%} as demographic_dimension_count
from {{ source("gp_api", "voter_file_filter") }}
