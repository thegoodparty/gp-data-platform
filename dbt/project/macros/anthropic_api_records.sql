{#-
    The five Claude Enterprise Analytics feeds, combining the dated Airbyte archive
    copies with the Astro loader rows, projected into the Airbyte column shape.

    Days before `anthropic_astro_start_date` read the archive copy only and days on
    or after it read Astro rows only, so no key can fall back across the boundary.
    Astro rows join to attempts in the run log, so rows from an interrupted attempt
    never surface, and each natural key keeps its newest read. Both sides cast to
    the archive's types; the loader lands VARIANT blocks, serialized with to_json
    to match the archive's JSON strings.
-#}
{% macro anthropic_api_records(feed, day_column, key_columns, data_columns) %}
    {% set astro_table = source("anthropic", "anthropic_api_" ~ feed) %}
    {% set runs_table = source("anthropic", "anthropic_analytics_runs") %}
    {% set archive_table = source(
        "archives",
        "airbyte_source__anthropic_api_" ~ feed ~ "_archived_20261218",
    ) %}
    {% set cut_date = var("anthropic_astro_start_date", "2026-11-16") %}
    {% set variant_columns = [
        "actor",
        "user",
        "chat_metrics",
        "claude_code_metrics",
        "cowork_metrics",
        "design_metrics",
        "office_metrics",
        "science_metrics",
    ] %}
    {% set types = {
        "cost_report": {
            "starting_at": "timestamp",
            "ending_at": "timestamp",
            "results": "string",
        },
        "usage_report": {
            "starting_at": "timestamp",
            "ending_at": "timestamp",
            "results": "string",
        },
        "user_cost_report": {
            "starting_at": "timestamp",
            "ending_at": "timestamp",
            "user_id": "string",
            "actor": "string",
            "amount": "string",
            "list_amount": "string",
            "currency": "string",
            "requests": "bigint",
        },
        "users": {
            "activity_date": "date",
            "user_id": "string",
            "user": "string",
            "chat_metrics": "string",
            "claude_code_metrics": "string",
            "cowork_metrics": "string",
            "design_metrics": "string",
            "office_metrics": "string",
            "science_metrics": "string",
            "web_search_count": "bigint",
            "last_activity_date": "string",
        },
        "summaries": {
            "starting_at": "timestamp",
            "ending_at": "timestamp",
            "assigned_seat_count": "bigint",
            "pending_invite_count": "bigint",
            "daily_active_user_count": "bigint",
            "weekly_active_user_count": "bigint",
            "monthly_active_user_count": "bigint",
            "chat_daily_active_user_count": "bigint",
            "chat_weekly_active_user_count": "bigint",
            "chat_monthly_active_user_count": "bigint",
            "claude_code_daily_active_user_count": "bigint",
            "claude_code_weekly_active_user_count": "bigint",
            "claude_code_monthly_active_user_count": "bigint",
            "cowork_daily_active_user_count": "bigint",
            "cowork_weekly_active_user_count": "bigint",
            "cowork_monthly_active_user_count": "bigint",
            "claude_design_daily_active_user_count": "bigint",
            "claude_design_weekly_active_user_count": "bigint",
            "claude_design_monthly_active_user_count": "bigint",
            "office_agent_daily_active_user_count": "bigint",
            "office_agent_weekly_active_user_count": "bigint",
            "office_agent_monthly_active_user_count": "bigint",
            "science_daily_active_user_count": "bigint",
            "science_weekly_active_user_count": "bigint",
            "science_monthly_active_user_count": "bigint",
            "science_entitled_user_count": "bigint",
            "daily_adoption_rate": "double",
            "weekly_adoption_rate": "double",
            "monthly_adoption_rate": "double",
        },
    }[feed] %}
    {#- A timestamp bucket compares at a fixed UTC instant, a date column as a date, so the cut
        does not move with the session timezone. -#}
    {% set is_date_cut = types[day_column] == "date" %}

    archive_rows as (
        select
            _airbyte_raw_id,
            _airbyte_extracted_at,
            _airbyte_meta,
            _airbyte_generation_id,
            {% for column in data_columns %}
                cast({{ column }} as {{ types[column] }}) as {{ column }}
                {% if not loop.last %},{% endif %}
            {% endfor %}
        from {{ archive_table }}
        {% if is_date_cut %} where {{ day_column }} < date '{{ cut_date }}'
        {% else %}
            where
                cast({{ day_column }} as timestamp)
                < cast('{{ cut_date }}T00:00:00+00:00' as timestamp)
        {% endif %}
    ),

    astro_marked as (
        select astro.*, runs.completed_at
        from {{ astro_table }} as astro
        inner join {{ runs_table }} as runs on astro.attempt_id = runs.attempt_id
        {% if is_date_cut %} where astro.{{ day_column }} >= date '{{ cut_date }}'
        {% else %}
            where
                cast(astro.{{ day_column }} as timestamp)
                >= cast('{{ cut_date }}T00:00:00+00:00' as timestamp)
        {% endif %}
    ),

    astro_ranked as (
        select
            astro.*,
            row_number() over (
                partition by
                    {% for column in key_columns %}
                        {% if types[column] == "timestamp" %}
                            cast(astro.{{ column }} as timestamp)
                        {% else %} astro.{{ column }}
                        {% endif %}
                        {% if not loop.last %},{% endif %}
                    {% endfor %}
                order by
                    astro.extracted_at desc,
                    astro.completed_at desc,
                    astro.attempt_id desc
            ) as _row_rank
        from astro_marked as astro
    ),

    astro_rows as (
        select
            cast(null as string) as _airbyte_raw_id,
            extracted_at as _airbyte_extracted_at,
            '{"sync_id":null,"changes":[]}' as _airbyte_meta,
            cast(0 as bigint) as _airbyte_generation_id,
            {% for column in data_columns %}
                {% if column in variant_columns %} to_json({{ column }})
                {% else %} cast({{ column }} as {{ types[column] }})
                {% endif %} as {{ column }}
                {% if not loop.last %},{% endif %}
            {% endfor %}
        from astro_ranked
        where _row_rank = 1
    ),

    source as (
        select *
        from archive_rows
        union all
        select *
        from astro_rows
    ),
{%- endmacro %}  {#- The trailing comma above is for the caller, which appends its own CTE. -#}
