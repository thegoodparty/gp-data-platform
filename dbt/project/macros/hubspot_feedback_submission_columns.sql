{#-
    The published column list of the feedback submissions compatibility model, as (name, type)
    pairs.

    Name and type only, deliberately. The two inputs do not have the same shape: the frozen Airbyte
    table carries one `properties` JSON column, and the companion landing carries flat columns named
    by HubSpot's own property keys. So a single (name, type, expression) list cannot drive both, and
    an earlier draft of this cutover pretended it could. Each branch supplies its own expression
    against this shared list, which is what keeps the published names and types identical while
    letting the two branches read their own sources honestly.

    The list drives the model's final projection and its typed-empty branch, so the two cannot drift.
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
