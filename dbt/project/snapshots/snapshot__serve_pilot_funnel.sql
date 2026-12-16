-- History of the Serve pilot stages that HubSpot keeps only as a current value,
-- so the dashboard can show their change since 30 days ago. The product stages
-- carry their own dates and are left out. Rows open on the 12-hour prod build,
-- so a stage's date is accurate to that build, and no history exists before the
-- first run. The post_hook keeps 90 days of Delta history because predictive
-- optimization vacuums this schema on the default 7-day window.
{% snapshot snapshot__serve_pilot_funnel %}
    {{
        config(
            unique_key="elected_office_id",
            strategy="check",
            check_cols=[
                "is_pilot_eligible",
                "has_meeting_booked",
                "has_meeting_attended",
            ],
            hard_deletes="invalidate",
            tags=["analytics", "serve", "snapshot"],
            post_hook="alter table {{ this }} set tblproperties ('delta.deletedFileRetentionDuration' = 'interval 90 days', 'delta.logRetentionDuration' = 'interval 90 days')",
        )
    }}
    select
        elected_office_id, is_pilot_eligible, has_meeting_booked, has_meeting_attended
    from {{ ref("serve_pilot_funnel") }}
{% endsnapshot %}
