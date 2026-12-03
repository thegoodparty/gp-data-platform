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
