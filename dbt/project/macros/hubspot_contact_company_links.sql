{#-
    Guards for the contact company links feed.

    The missing-relation guard raises, because a build that cannot see its landing
    table is an outage and the #1469 pattern says so.

    The two conditions after that warn instead, and the model keeps today's
    behaviour. Staging is a view that roughly seventeen models read, including the
    reverse-ETL send that depends on the midday build, and the loader DAG promises a
    contacts failure delays no build. A compiler error here would skip every one of
    them for a feed that has only stopped being fresher than the frozen array. So
    the snapshot branch emits nothing and the warning names both runs' counts, which
    is the same information a failed build would have carried.
-#}
{% macro companion_contact_company_links_share_floor_percent() %}
    {#- The newest run's share of contacts with a link must stay at or above this
        percentage of the previous run's. A share rather than a count: the merge
        job lowers both sides at once, so the share holds while the count drops. -#}
    {{ return(90) }}
{% endmacro %}


{% macro companion_contact_company_links_share_is_low(
    contacts_read,
    contacts_with_links,
    previous_contacts_read,
    previous_contacts_with_links,
    floor_percent=none
) %}
    {#- Whether a run's link share has collapsed against the previous run's.

        False when there is nothing to compare: a single completed run, or a run
        that read nothing. Comparing against a one-run history would trip on every
        first run, and a zero denominator has no share to compare. -#}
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
    {#- Whether the feed has a completed run whose link share held, warning loudly
        when it does not.

        False emits no snapshot rows, so the model falls back to history union the
        frozen array, which is what it did before the loader existed. The marker row
        in `runs` is what makes a read publishable, so a marker that is absent means
        no complete read has finished, and a share that collapsed means the loader
        landed a broken response shape. Both are worth seeing in the log; neither is
        worth skipping seventeen downstream models for. -#}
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
    {#- Contacts whose normalized company set differs from the row the incremental
        target already holds, so a link-only change is re-processed rather than
        filtered out by the watermark.

        Normalized means sorted and de-duplicated, so the array's order is not a
        change. `<=>` rather than `=` because a contact that gained its first link
        has an incremental row with no extra_companies and a source row that has
        one, and that pair must count as differing rather than as unknown. -#}
    select current_row.contact_id
    from {{ target }} as current_row
    inner join {{ source }} as source_row on source_row.id = current_row.contact_id
    where
        array_sort(array_distinct(source_row.companies))
        <=> array_sort(array_distinct(current_row.extra_companies))
        = false
{% endmacro %}
