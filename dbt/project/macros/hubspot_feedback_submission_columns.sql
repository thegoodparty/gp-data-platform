{#-
    The published (name, type) pairs of the compatibility model.

    Name and type only: the two inputs do not share a shape (Airbyte carries one `properties` JSON
    column, the landing carries flat columns), so each branch supplies its own expression. One
    (name, type, expression) list cannot drive both.
-#}
{% macro hubspot_feedback_submission_columns() %}
    {%- set columns = [
        ("submission_id", "string"),
        ("hs_survey_id", "string"),
        ("survey_name", "string"),
        ("survey_type", "string"),
        ("survey_channel", "string"),
        ("submitted_at", "timestamp"),
        ("response_group", "string"),
        ("response_content", "string"),
        ("submission_url", "string"),
        ("hs_contact_id", "string"),
        ("contact_email", "string"),
        ("contact_first_name", "string"),
        ("contact_last_name", "string"),
        ("pmf_response", "string"),
        ("pmf_additional_feedback", "string"),
        ("satisfaction_rating", "string"),
        ("satisfaction_stars", "int"),
        ("survey_additional_notes", "string"),
        ("user_research_opt_in", "string"),
        ("win_user_research_opt_in", "string"),
        ("feature_request", "string"),
        ("created_at", "timestamp"),
        ("updated_at", "timestamp"),
        ("_airbyte_extracted_at", "timestamp"),
    ] -%}
    {{ return(columns) }}
{% endmacro %}


{#- The companion-side expression for each published column: the landing carries flat columns. -#}
{% macro _companion_expression(name) %}
    {%- set expressions = {
        "submission_id": "record_id",
        "hs_survey_id": "hs_survey_id",
        "survey_name": "hs_survey_name",
        "survey_type": "hs_survey_type",
        "survey_channel": "hs_survey_channel",
        "submitted_at": "try_cast(hs_submission_timestamp as timestamp)",
        "response_group": "hs_response_group",
        "response_content": "hs_content",
        "submission_url": "hs_submission_url",
        "hs_contact_id": "hs_contact_id",
        "contact_email": "hs_contact_email_rollup",
        "contact_first_name": "hs_contact_firstname",
        "contact_last_name": "hs_contact_lastname",
        "pmf_response": "pmf_survey_4_options",
        "pmf_additional_feedback": "pmf_additional_feedback",
        "satisfaction_rating": "user_satisfaction_rating",
        "satisfaction_stars": "try_cast(user_satisfaction_stars as int)",
        "survey_additional_notes": "survey_additional_notes",
        "user_research_opt_in": "user_research_opt_in",
        "win_user_research_opt_in": "win_user_research_opt_in",
        "feature_request": "feature_request",
        "created_at": "try_cast(hs_created_at as timestamp)",
        "updated_at": "try_cast(hs_updated_at as timestamp)",
        "_airbyte_extracted_at": "extracted_at",
    } -%}
    {{ return(expressions[name]) }}
{% endmacro %}
