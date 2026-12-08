{#-
    Guards for the contact company links feed. A missing landing relation raises, the
    #1469 rule; the run-health conditions warn and apply no snapshot, because about
    seventeen models read the staging view and a contacts failure must delay no build.
-#}
{% macro companion_contact_company_links_share_floor_percent() %}
    {#- The newest run's link share must stay at or above this percentage of the
        previous run's. A share, not a count: merges lower both sides at once. -#}
    {{ return(90) }}
{% endmacro %}


{% macro companion_contact_company_links_share_is_low(
    contacts_read,
    contacts_with_links,
    previous_contacts_read,
    previous_contacts_with_links,
    floor_percent=none
) %}
    {#- Whether a run's link share has collapsed against the previous run's. False when
        there is nothing to compare, so the first run cannot trip it. -#}
    {%- set floor = (
        floor_percent
        if floor_percent is not none
        else companion_contact_company_links_share_floor_percent()
    ) -%}
    {%- if contacts_read in (none, 0) or previous_contacts_read in (
        none,
        0,
    ) or contacts_with_links is none or previous_contacts_with_links is none -%}
        {{ return(false) }}
    {%- endif -%}
    {{
        return(
            (contacts_with_links / contacts_read)
            < (previous_contacts_with_links / previous_contacts_read) * floor / 100
        )
    }}
{% endmacro %}


{% macro companion_contact_company_links_snapshot_usable(model_name, runs) %}
    {#- Whether the feed has a completed run whose link share held. False warns and
        emits no snapshot, so the model keeps history union the frozen array. -#}
    {%- set recent = run_query(
        "select run_id, completed_at, contacts_read, contacts_with_links from "
        ~ runs
        ~ " order by completed_at desc, run_id desc limit 2"
    ) -%}
    {%- set rows = recent.rows -%}
    {%- if rows | length == 0 -%}
        {{
            log(
                model_name
                ~ ": no completed run in "
                ~ runs
                ~ ". The link loader has not finished a read, so this build keeps the frozen company arrays and applies no snapshot.",
                info=True,
            )
        }}
        {{ return(false) }}
    {%- endif -%}
    {%- if rows | length > 1 -%}
        {%- set newest = rows[0] -%}
        {%- set previous = rows[1] -%}
        {%- if companion_contact_company_links_share_is_low(
            newest[2], newest[3], previous[2], previous[3]
        ) -%}
            {{
                log(
                    model_name
                    ~ ": the newest completed run ("
                    ~ newest[0]
                    ~ ") linked "
                    ~ newest[3]
                    ~ " of "
                    ~ newest[2]
                    ~ " contacts read, below "
                    ~ companion_contact_company_links_share_floor_percent()
                    ~ "% of the previous run ("
                    ~ previous[0]
                    ~ "), which linked "
                    ~ previous[3]
                    ~ " of "
                    ~ previous[2]
                    ~ ". A broken response shape lands every contact with no links, so this build applies no snapshot and keeps the frozen company arrays.",
                    info=True,
                )
            }}
            {{ return(false) }}
        {%- endif -%}
    {%- endif -%}
    {{ return(true) }}
{% endmacro %}


{% macro hubspot_contacts_company_set_changed(target, source) %}
    {#- Contacts whose normalized company set differs from the incremental target's
        row, so a link-only change is not filtered out by the watermark. `<=>` treats a
        null on one side against a value as differing rather than unknown. -#}
    select current_row.contact_id
    from {{ target }} as current_row
    inner join {{ source }} as source_row on source_row.id = current_row.contact_id
    where
        array_sort(array_distinct(source_row.companies))
        <=> array_sort(array_distinct(current_row.extra_companies))
        = false
{% endmacro %}
