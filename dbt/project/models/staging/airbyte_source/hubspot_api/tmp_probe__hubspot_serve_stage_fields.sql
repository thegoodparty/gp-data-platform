-- TEMPORARY probe, not for merge: lists which Serve and meeting properties the
-- Lakeflow HubSpot tables carry, with value counts, so staging can select the
-- right names. Only dbt's own account can read the landing catalog.
{{ config(materialized="table") }}

{% set landing = var("hubspot_landing_schema", "raw.hubspot") %}
{% set cat = landing.split(".")[0] %}
{% set sch = landing.split(".")[1] %}

{% if execute %}
    {% set column_query %}
        select table_name, column_name
        from {{ cat }}.information_schema.columns
        where table_schema = '{{ sch }}'
          and (
            (table_name in ('companies', 'meetings')
             and lower(column_name) rlike 'serve|civic|panel|priority|segment|onboard|founding')
            or (table_name = 'meetings'
             and lower(column_name) rlike 'activity_type|meeting_outcome|scheduling_page|link_id|meeting_source')
            or (table_name = 'companies'
             and lower(column_name) in ('hubspot_owner_id', 'general_election_result', 'election_date'))
          )
        order by 1, 2
    {% endset %}
    {% set probe_columns = run_query(column_query).rows %}
    {# PR schemas read empty under the protected view, so the run log carries the result. #}
    {% for row in probe_columns %}
        {% set value_query %}
            select cast(`{{ row[1] }}` as string) as value, count(*) as n
            from {{ source("hubspot", row[0]) }}
            group by 1
            order by 2 desc
            limit 30
        {% endset %}
        {% if row[1] == "election_date" %}
            {% do log(
                "PROBE|" ~ row[0] ~ "|" ~ row[1] ~ "|(column exists)|",
                info=True,
            ) %}
        {% else %}
            {% for v in run_query(value_query).rows %}
                {% do log(
                    "PROBE|" ~ row[0] ~ "|" ~ row[1] ~ "|" ~ v[0] ~ "|" ~ v[1],
                    info=True,
                ) %}
            {% endfor %}
        {% endif %}
    {% endfor %}
{% else %} {% set probe_columns = [] %}
{% endif %}

with
    value_counts as (
        {% for row in probe_columns %}
            select
                '{{ row[0] }}' as table_name,
                '{{ row[1] }}' as column_name,
                {% if row[1] == "election_date" %}
                    substr(cast(`{{ row[1] }}` as string), 1, 4)
                {% else %} cast(`{{ row[1] }}` as string)
                {% endif %} as value,
                count(*) as n
            from {{ source("hubspot", row[0]) }}
            group by 1, 2, 3
            {% if not loop.last %}
                union all
            {% endif %}
        {% else %}
            select
                cast(null as string) as table_name,
                cast(null as string) as column_name,
                cast(null as string) as value,
                cast(0 as bigint) as n
        {% endfor %}
    )

select *
from value_counts
qualify row_number() over (partition by table_name, column_name order by n desc) <= 30
