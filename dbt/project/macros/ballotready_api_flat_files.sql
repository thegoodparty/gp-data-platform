{#- Helpers for the int__ballotready_api_* models that rebuild the BallotReady S3 flat files. -#}
{% macro ballotready_ruby_hash_list(array_column, fields, renames={}) %}
    {#- Render an array of structs as the file's Ruby-hash text, e.g.
        [{"name"=>"Democratic", "short_name"=>"D"}], since downstream reads those columns with
        regexes. A null field renders as nil, as Ruby printed it. -#}
    case
        when {{ array_column }} is null
        then '[]'
        else
            concat(
                '[',
                array_join(
                    transform(
                        {{ array_column }},
                        element -> concat(
                            '{',
                            concat_ws(
                                ', ',
                                {% for field in fields %}
                                    concat(
                                        '"{{ renames.get(field, field) }}"=>',
                                        coalesce(
                                            concat('"', element.{{ field }}, '"'), 'nil'
                                        )
                                    )
                                    {% if not loop.last %},{% endif %}
                                {% endfor %}
                            ),
                            '}'
                        )
                    ),
                    ', '
                ),
                ']'
            )
    end
{% endmacro %}


{% macro ballotready_s3_first_seen(stream, id_column) %}
    {#- The first S3 file date that carried each id, across the frozen Airbyte and the landed
        copies, so first_seen_at agrees with what the file-date filter research uses returned. -#}
    (
        select try_cast({{ id_column }} as bigint) as id, min(file_date) as first_seen
        from
            (
                select
                    {{ id_column }},
                    cast(
                        try_to_timestamp(
                            regexp_extract(
                                _ab_source_file_url, '([0-9]{4}_[0-9]{2}_[0-9]{2})', 1
                            ),
                            'yyyy_MM_dd'
                        ) as date
                    ) as file_date
                from {{ source("airbyte_source", "ballotready_s3_" ~ stream) }}
                union all
                select {{ id_column }}, _source_filename_date as file_date
                from {{ source("ballotready", stream) }}
            ) as files
        group by 1
    )
{% endmacro %}


{% macro ballotready_office_holders_file_deliveries() %}
    {#- Every S3 office-holder delivery, frozen and landed, with its file date, so a reader can
        take a term's latest delivery rather than mix values across files. -#}
    (
        select
            office_holder_id,
            candidacy_id,
            tier,
            position_name,
            state,
            level,
            mtfcc,
            geo_id,
            is_judicial,
            number_of_seats,
            normalized_position_id,
            normalized_position_name,
            sub_area_name,
            sub_area_value,
            cast(
                try_to_timestamp(
                    regexp_extract(
                        _ab_source_file_url, '([0-9]{4}_[0-9]{2}_[0-9]{2})', 1
                    ),
                    'yyyy_MM_dd'
                ) as date
            ) as file_date
        from {{ source("airbyte_source", "ballotready_s3_office_holders_v3") }}
        union all
        select
            office_holder_id,
            candidacy_id,
            tier,
            position_name,
            state,
            level,
            mtfcc,
            geo_id,
            is_judicial,
            number_of_seats,
            normalized_position_id,
            normalized_position_name,
            sub_area_name,
            sub_area_value,
            _source_filename_date as file_date
        from {{ source("ballotready", "office_holders_v3") }}
    )
{% endmacro %}
