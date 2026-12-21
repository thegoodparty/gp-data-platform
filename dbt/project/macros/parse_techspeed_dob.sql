{#
    Parse a TechSpeed date of birth from a text expression. Compact MMddyyyy
    values with seven or eight digits are padded to eight before parsing; any
    other all-digit value is malformed compact data and returns null rather
    than falling through to permissive casting. Separated values keep the
    existing ISO, M-d-yyyy and M-d-yy order. Dates outside 1900-01-01 through
    today are null.
#}
{% macro parse_techspeed_dob(column) %}
    {%- set trimmed = "trim(" ~ column ~ ")" -%}
    {%- set normalized = "replace(" ~ column ~ ", '/', '-')" -%}
    {%- set parsed -%}
        case
            when {{ trimmed }} rlike '^[0-9]{7,8}$'
            then try_to_date(lpad({{ trimmed }}, 8, '0'), 'MMddyyyy')
            when {{ trimmed }} rlike '^[0-9]+$' then null
            else
                coalesce(
                    try_cast({{ normalized }} as date),
                    try_to_date({{ normalized }}, 'M-d-yyyy'),
                    try_to_date({{ normalized }}, 'M-d-yy')
                )
        end
    {%- endset -%}
    case
        when {{ parsed }} between date '1900-01-01' and current_date() then {{ parsed }}
    end
{% endmacro %}
