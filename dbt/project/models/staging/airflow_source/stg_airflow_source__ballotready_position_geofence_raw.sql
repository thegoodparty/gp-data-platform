{{
    config(
        materialized="incremental",
        incremental_strategy="merge",
        unique_key="requested_id",
    )
}}

{{ br_current_rows("ballotready_position_geofence_raw") }}

select
    requested_id,
    loaded_at,
    cast(get_json_object(payload, '$.databaseId') as int) as database_id,
    get_json_object(payload, '$.id') as id,
    transform(
        coalesce(
            from_json(
                get_json_object(payload, '$.geofences.nodes'),
                'array<struct<databaseId:int,validFrom:date,validTo:date>>'
            ),
            array()
        ),
        g -> named_struct(
            'database_id',
            g.databaseid,
            'valid_from',
            g.validfrom,
            'valid_to',
            g.validto
        )
    ) as geofences,
    cast(get_json_object(payload, '$.updatedAt') as timestamp) as updated_at
from current_rows
