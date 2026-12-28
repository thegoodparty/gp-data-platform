-- Drift guard: every named leg of the two Win metrics must resolve to a win_*
-- family via amplitude_event_family. Fails (returns rows) if a leg classifies to a
-- non-Win family, which would put non-Win events into the Win metrics and the Win
-- activity rollups.
--
-- Static, so it catches a bad leg before the event appears in the stream. The
-- mart_analytics.amplitude_events `is_win or not is_recurrent` test covers
-- observed rows. The legs are read from the declarations, not retyped here.
--
-- The tags below deliberately do not left-trim their whitespace. Trimming pulls
-- the preamble up onto the last comment line above and takes the `with` with it,
-- so the query compiles commented out and fails on the first paren.
{% set anchored_metrics = ["win_active_candidates_30d", "win_activated_users"] %}
{% set names = [] %}
{% if execute %}
    {%- for metric_name in anchored_metrics -%}
        {%- for leg in metric_anchored_events(metric_name) -%}
            {#- A pathed leg is a slice of a site-wide event ('Viewed' at
                '/dashboard'), which has no Win family, so it is out of scope. -#}
            {%- if not leg["path"] and leg["event"] not in names -%}
                {%- do names.append(leg["event"]) -%}
            {%- endif -%}
        {%- endfor -%}
    {%- endfor -%}
{% endif %}

with
    recurrent_events(event_type) as (
        values
            {%- if names | length == 0 %}
                -- Parse time only: the graph is empty, so emit a row the check passes
                -- on.
                ('Voter Outreach - Campaign Completed')
            {%- else %}
                {%- for event in names | sort %}
                    ('{{ event }}'){{ "," if not loop.last }}
                {%- endfor %}
            {%- endif %}
    )

select event_type, {{ amplitude_event_family("event_type") }} as family
from recurrent_events
where {{ amplitude_event_family("event_type") }} not like 'win_%'
