{% macro hubspot_contacts_company_set_changed(target, source) %}
    {#- Contacts whose normalized company set differs from the incremental target's
        row, so a link-only change is not filtered out by the watermark. `<=>` treats a
        null on one side against a value as differing rather than unknown. -#}
    select current_row.contact_id
    from {{ target }} as current_row
    inner join {{ source }} as source_row on source_row.id = current_row.contact_id
    where
        array_sort(array_distinct(source_row.companies))
        <=> array_sort(array_distinct(current_row.extra_companies))
        = false
{% endmacro %}
