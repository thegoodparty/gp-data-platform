-- Per-run history of the published positions. When BallotReady retires a
-- position it drops out of the current set, and this history keeps the last
-- row we published so m_election_api__position can keep serving it to the
-- organizations that still reference it. The history cannot be rebuilt after
-- the fact, so the post_hook keeps 90 days of Delta history against the
-- default 7-day vacuum.
{% snapshot snapshot__int__election_api_position_current %}
    {{
        config(
            unique_key="id",
            strategy="check",
            check_cols="all",
            hard_deletes="invalidate",
            tags=["election_api", "position", "snapshot"],
            post_hook="alter table {{ this }} set tblproperties ('delta.deletedFileRetentionDuration' = 'interval 90 days', 'delta.logRetentionDuration' = 'interval 90 days')",
        )
    }}
    select
        id,
        br_database_id,
        br_position_id,
        name,
        state,
        level,
        district_id,
        created_at,
        updated_at,
        is_win_icp,
        is_serve_icp,
        salary
    from {{ ref("int__election_api_position_current") }}
{% endsnapshot %}
