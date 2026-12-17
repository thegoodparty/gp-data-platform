-- TEMPORARY probe, not for merge: counts no-show and cancelled meetings by outcome,
-- type, year and whether they link to a contact, to find why the Serve funnel sees
-- so few no-shows. Only dbt's own account can read the landing catalog.
{{ config(materialized="table") }}

{% set probe_sql %}
    with
        meetings as (
            select
                cast(hs_object_id as string) as id,
                nullif(trim(hs_activity_type), '') as meeting_type,
                nullif(trim(hs_meeting_outcome), '') as meeting_outcome,
                year(try_cast(hs_meeting_start_time as timestamp)) as start_year
            from {{ source("hubspot", "meetings") }}
            qualify
                row_number() over (
                    partition by hs_object_id order by hs_lastmodifieddate desc
                )
                = 1
        ),

        links as (
            select activity_id as id, contact_ids_json
            from {{ ref("int__hubspot_activity_contact_associations") }}
            where activity_type = 'MEETING'
        )

    select
        m.meeting_outcome,
        coalesce(m.meeting_type, '(none)') as meeting_type,
        m.start_year,
        case
            when l.id is null then 'no snapshot'
            when coalesce(l.contact_ids_json, '[]') = '[]' then 'no contact'
            else 'contact'
        end as contact_link,
        count(*) as n
    from meetings as m
    left join links as l on l.id = m.id
    where
        upper(m.meeting_outcome) rlike 'NO.SHOW|CANCEL|SERVE'
        or m.meeting_type = 'CaS - Win to Serve'
    group by all
{% endset %}

{% if execute %}
    {# PR schemas read empty under the protected view, so the run log carries the result. #}
    {% for r in run_query(probe_sql).rows %}
        {% do log(
            "PROBE|"
            ~ r[0]
            ~ "|"
            ~ r[1]
            ~ "|"
            ~ r[2]
            ~ "|"
            ~ r[3]
            ~ "|"
            ~ r[4],
            info=True,
        ) %}
    {% endfor %}
{% endif %}

{{ probe_sql }}
