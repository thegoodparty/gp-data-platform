{#- A hash of a quote's words with case, spacing and punctuation removed, so two
    quotes that differ only in those count as the same quote. A hash lets the
    intermediate models compare quotes without holding their text. -#}
{% macro resident_quote_text_key(column) -%}
    xxhash64(regexp_replace(lower({{ column }}), '[^a-z0-9]', ''))
{%- endmacro %}
