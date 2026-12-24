{#
    Classifiers for whether a HubSpot sales or CaS contact actually happened.
    One definition shared by int__user_hubspot_touches and serve_pilot_funnel.

    hubspot_meeting_outcome_family(outcome) groups the "Meeting outcome"
    (hs_meeting_outcome) into:
      held        the meeting took place. COMPLETED plus every custom label that
                  records a decision made in the meeting (MOFU, middle funnel,
                  SALES REJECTED, ALREADY SIGNED UP, SERVE opt-in/reject/DIFY),
                  and the onboarding labels, which have their own NO SHOW twin.
      no_show     booked, the person did not come.
      canceled    canceled before it happened.
      rescheduled moved; the new time is a separate meeting record.
      scheduled   booked and never updated. Does not mean it failed to happen:
                  reps often leave SCHEDULED in place after the meeting.
      unknown     no outcome recorded.
      handoff     passed to another rep (MOVE TO JARED, ended 2025-07).
      unmapped    a label this macro has not seen. The accepted_values test on
                  meeting_outcome_family warns when one appears.

    Every label seen as of 2026-12-24 is listed, misspellings included.
#}
{% macro hubspot_meeting_outcome_family(outcome) %}
    case
        when {{ outcome }} is null
        then 'unknown'
        when
            upper(trim({{ outcome }})) in (
                'COMPLETED',
                'CAS - MEETING COMPLETED',
                'CAS - ONBOARDING MEETING',
                'POL - ONBOARDING MEETING',
                'MOFU - FULL PRO QUALIFIED',
                'MOFU - BOOKED FULL PRO QUALIFIED',
                'MOFU - FREE SIGNS ONLY',
                'MOFU - FREE TEXTS ONLY',
                'MIDDEL FUNNEL VERBAL PRO',
                'MIDDLE FUNNEL PROVIDED SOLUTION',
                'MIDDLE FUNNEL PRO SIGNUP',
                'SALES REJECTED',
                'ALREADY SIGNED UP',
                'SERVE - OPT-IN',
                'SERVE - REJECTED',
                'SERVE - DIFY'
            )
        then 'held'
        when
            upper(trim({{ outcome }}))
            in ('NO_SHOW', 'CAS - ONBOARDING NO SHOW', 'SERVE - NO SHOW')
        then 'no_show'
        when upper(trim({{ outcome }})) = 'CANCELED'
        then 'canceled'
        when upper(trim({{ outcome }})) in ('RESCHEDULED', 'MANUALLY RESCHEDULE')
        then 'rescheduled'
        when upper(trim({{ outcome }})) in ('SCHEDULED', 'CAS - MEETING SCHEDULED')
        then 'scheduled'
        when upper(trim({{ outcome }})) = 'MOVE TO JARED'
        then 'handoff'
        else 'unmapped'
    end
{% endmacro %}

{#
    hubspot_contact_level(channel, meeting_outcome_family, call_outcome_family)
    says whether a call or meeting reached the person:
      held                   a held meeting or a connected call.
      contacted_unconfirmed  logged, but the record cannot say whether it
                             happened: a SCHEDULED, blank, handed-off or unmapped
                             meeting, or a call with no usable disposition.
      none                   it did not happen: a no-show, cancellation or
                             reschedule, or a call that did not connect.
    Null for every other channel, so an email is never read as "no contact".
#}
{% macro hubspot_contact_level(channel, meeting_outcome_family, call_outcome_family) %}
    case
        when {{ channel }} = 'meeting'
        then
            case
                when {{ meeting_outcome_family }} = 'held'
                then 'held'
                when
                    {{ meeting_outcome_family }}
                    in ('no_show', 'canceled', 'rescheduled')
                then 'none'
                else 'contacted_unconfirmed'
            end
        when {{ channel }} = 'call'
        then
            case
                when startswith({{ call_outcome_family }}, 'connected_')
                then 'held'
                when {{ call_outcome_family }} = 'not_connected'
                then 'none'
                else 'contacted_unconfirmed'
            end
    end
{% endmacro %}
