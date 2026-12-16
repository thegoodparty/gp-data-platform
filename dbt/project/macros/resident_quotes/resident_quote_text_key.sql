{#- Turns a quote into a fingerprint that ignores case, spacing and
    punctuation, so "Fix the roads." and "fix the roads" count as the same
    quote. It is a hash so that models can compare quotes without storing the
    text. -#}
{% macro resident_quote_text_key(column) -%}
    xxhash64(regexp_replace(lower({{ column }}), '[^a-z0-9]', ''))
{%- endmacro %}
