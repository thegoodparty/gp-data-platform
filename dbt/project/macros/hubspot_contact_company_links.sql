{#-
    Guards for the contact company links feed. Each one fails the build before
    int__hubspot_contacts_w_companies reads a company set that is empty or stale,
    because that model's incremental predicate only re-reads contacts the staging
    view has already moved, and a silently empty feed looks like "no links" rather
    than like a broken loader.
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
        that read nothing. Comparing against a one-run history would fail every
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


{% macro companion_contact_company_links_require_completed_run(model_name, runs) %}
    {#- Whether the feed has a completed run to read, raising when it must.

        A build with no completed run would take the empty branch, and every
        downstream comparison would pass while proving nothing. So in prod and in
        CI this fails, and only a dev run that overrides the landing var gets the
        empty set. -#}
    {%- set recent = run_query(
        "select run_id, completed_at, contacts_read, contacts_with_links from "
        ~ runs
        ~ " order by completed_at desc, run_id desc limit 2"
    ) -%}
    {%- set rows = recent.rows -%}
    {%- if rows | length == 0 -%}
        {%- if companion_landing_must_exist() -%}
            {{
                exceptions.raise_compiler_error(
                    model_name
                    ~ ": no completed run in "
                    ~ runs
                    ~ ". The link loader has not finished a read, so every company set would fall back to the frozen array and the cutover would prove nothing."
                )
            }}
        {%- endif -%}
        {{
            log(
                model_name
                ~ " reads the frozen company arrays alone: no completed run in "
                ~ runs,
                info=True,
            )
        }}
        {{ return(false) }}
    {%- endif -%}
    {%- if rows | length > 1 -%}
        {%- set newest = rows[0] -%}
        {%- set previous = rows[1] -%}
        {%- set low = companion_contact_company_links_share_is_low(
            newest[2], newest[3], previous[2], previous[3]
        ) -%}
        {%- if low -%}
            {{
                exceptions.raise_compiler_error(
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
                    ~ ". A broken response shape lands every contact with no links, so this fails rather than replacing every company set with an empty one."
                )
            }}
        {%- endif -%}
    {%- endif -%}
    {{ return(true) }}
{% endmacro %}
