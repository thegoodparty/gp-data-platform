{{ config(materialized="view") }}

/*
    Exposure of int__amplitude_events_classified into mart_analytics (Sigma
    reads marts only). View, not table: a thin projection over a large event
    table doesn't justify storage duplication.

    family and product_area come from int__amplitude_event_catalog, and is_win /
    is_serve from the event's resolved product, so a shared feature counts for
    the product it was used from. Consumers must not re-derive product
    classification from event_type strings.

    is_recurrent and is_dashboard_view are compiled from the anchored_on legs of
    the two Win metrics, so they say exactly what the metrics and the Win
    activity rollups count:
      - is_dashboard_view: the legs of win_active_candidates_30d, including the
        'Viewed' at '/dashboard' page view.
      - is_recurrent: the legs of win_activated_users, self-reported outreach
        included, plus the named dashboard events. It leaves out the page view,
        so filtering dashboard activity on is_recurrent alone undercounts. Use
        is_dashboard_view for that.
*/
select
    * except (family, is_machine_emitted, event_product),
    -- The catalog skips a null event_type, which the family macro calls 'other'.
    coalesce(family, 'other') as family,
    coalesce(event_product = 'win', false) as is_win,
    coalesce(event_product = 'serve', false) as is_serve,
    -- The coalesces keep both flags false, never null, on a null event_type.
    coalesce(
        {{
            is_outreach_activation_event(
                "event_type",
                "event_properties:method::string",
                "event_properties:product::string",
                self_report=true,
            )
        }}
        or (
            {{ is_dashboard_view_event("event_type", "event_properties:path::string") }}
            and event_type != 'Viewed'
        ),
        false
    ) as is_recurrent,
    coalesce(
        {{ is_dashboard_view_event("event_type", "event_properties:path::string") }},
        false
    ) as is_dashboard_view
from {{ ref("int__amplitude_events_classified") }}
